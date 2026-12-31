"""
CogDB HTTP Server
=================
Enables serving Graph instances over HTTP for remote querying.
Supports multiple graphs on the same port with path-based routing.

Uses stdlib http.server for zero dependencies.
"""

from http.server import HTTPServer, BaseHTTPRequestHandler
from socketserver import ThreadingMixIn
import json
import threading
import time
import ast
import io
import keyword
import socket
import tokenize
from urllib.parse import urlparse

from cog.embeddings import stored_embeddings_only
from cog.templates import render_index_page, render_graph_row, render_status_page


# Version pulled dynamically when available
try:
    from importlib.metadata import version as pkg_version
    COGDB_VERSION = pkg_version('cogdb')
except Exception:
    COGDB_VERSION = "dev"


# Torque methods a query sent to the server may call: traversals and reads.
QUERY_METHODS = frozenset({
    'v', 'out', 'inc', 'both', 'has', 'hasr', 'tag', 'back',
    'all', 'count', 'first', 'one', 'scan', 'filter', 'unique', 'limit', 'skip',
    'is_', 'bfs', 'dfs', 'sim', 'k_nearest'
})
QUERY_STARTS = ('v(', 'scan(')

# Limits on a query string, checked before the interpreter's parser sees it.
# A query that nests deeply enough overflows the stack of the thread that
# parses or compiles it, and the process dies: there is no exception to
# catch. How deep that is depends on the thread's stack, not only on Python:
# measured with a chain of calls, Python 3.9 dies at about 140,000 calls on
# a 16 MB stack, 25,000 on 2 MB and 10,000 on 1 MB; Python 3.12 dies at 3,000
# on 1 MB. A traversal nests a few dozen levels.
#
# MAX_QUERY_LENGTH is in characters, and leaves room for a list of several
# thousand vertex ids. MAX_QUERY_NESTING counts the tokens that can each open
# one more level (a call, an attribute, an item, an operator, a keyword), so
# 500 allows a chain of 250 calls. MAX_QUERY_BRACKETS is how many brackets
# may be open at once: the parser spends the most stack on those.
#
# With these limits the deepest queries of thirteen shapes were answered,
# not died on, by Python 3.9 and 3.12 in threads with stacks of 2 MB, 1 MB,
# 512 KB and 256 KB (measured on macOS by setting threading.stack_size).
MAX_QUERY_LENGTH = 100000
MAX_QUERY_NESTING = 500
MAX_QUERY_BRACKETS = 50

_FLAT_OPERATORS = frozenset({',', ')', ']', '}', ':', '=', ';'})
_FLAT_KEYWORDS = frozenset({'True', 'False', 'None'})
_FSTRING_START = getattr(tokenize, 'FSTRING_START', None)  # Python 3.12 and later

_FILTER_COMPARISONS = (ast.Eq, ast.NotEq, ast.Lt, ast.LtE, ast.Gt, ast.GtE, ast.In, ast.NotIn,
                       ast.Is, ast.IsNot)

# bfs() and dfs(), and their parameters in positional order.
_SEARCHES = ('bfs', 'dfs')
_SEARCH_PARAMETERS = ('predicates', 'max_depth', 'min_depth', 'direction', 'until', 'unique')


def _check_literal(node):
    """A query argument: a constant, or a list, tuple, set or dict of them."""
    if isinstance(node, ast.Constant):
        if node.value is None or isinstance(node.value, (str, int, float, bool)):
            return
    elif isinstance(node, ast.UnaryOp) and isinstance(node.op, (ast.USub, ast.UAdd)):
        operand = node.operand
        if (isinstance(operand, ast.Constant) and isinstance(operand.value, (int, float))
                and not isinstance(operand.value, bool)):
            return
    elif isinstance(node, (ast.List, ast.Tuple, ast.Set)):
        for element in node.elts:
            _check_literal(element)
        return
    elif isinstance(node, ast.Dict):
        for key, value in zip(node.keys, node.values):
            if key is None:
                raise ValueError("Query arguments must be literal values")
            _check_literal(key)
            _check_literal(value)
        return
    raise ValueError("Query arguments must be literal values")


def _check_item_of_parameter(node, parameter):
    """x[0], x[-1], x[1:3], or an item or slice of one of those, where x is
    the filter function's parameter and the positions are constants."""
    value = node.value
    if isinstance(value, ast.Subscript):
        _check_item_of_parameter(value, parameter)
    elif not (isinstance(value, ast.Name) and value.id == parameter):
        raise ValueError("A filter function may only use its own argument")
    position = node.slice
    if isinstance(position, ast.Slice):
        for bound in (position.lower, position.upper, position.step):
            if bound is not None:
                _check_literal(bound)
    else:
        _check_literal(position)


def _check_filter_body(node, parameter):
    """The body of a filter function: comparisons of its one parameter, or
    of an item or slice of it, with constants, joined by and / or / not /
    if-else. No call, attribute or other name."""
    if isinstance(node, ast.BoolOp):
        for value in node.values:
            _check_filter_body(value, parameter)
    elif isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        _check_filter_body(node.operand, parameter)
    elif isinstance(node, ast.IfExp):
        for part in (node.test, node.body, node.orelse):
            _check_filter_body(part, parameter)
    elif isinstance(node, ast.Subscript):
        _check_item_of_parameter(node, parameter)
    elif isinstance(node, ast.Compare):
        if not all(isinstance(op, _FILTER_COMPARISONS) for op in node.ops):
            raise ValueError("A filter function may only compare its argument with constants")
        for operand in [node.left] + node.comparators:
            _check_filter_body(operand, parameter)
    elif isinstance(node, ast.Name):
        if node.id != parameter:
            raise ValueError("A filter function may only use its own argument")
    else:
        try:
            _check_literal(node)
        except ValueError:
            raise ValueError("A filter function may only compare its argument with constants")


def _check_argument(node):
    if isinstance(node, ast.Lambda):
        args = node.args
        if (len(args.args) != 1 or getattr(args, "posonlyargs", None) or args.kwonlyargs
                or args.vararg or args.kwarg or args.defaults or args.kw_defaults):
            raise ValueError("A filter function takes exactly one argument")
        _check_filter_body(node.body, args.args[0].arg)
    else:
        _check_literal(node)


def _nesting_bound(source):
    """Two upper bounds on how deeply the syntax tree of source nests, found
    without building the tree: the number of tokens that can open a level,
    and the most brackets open at one time. Text inside a string is one
    token, whatever it contains."""
    levels = open_brackets = most_open = 0
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type == tokenize.OP:
            text = token.string
            if text not in _FLAT_OPERATORS:
                levels += 1
                if text in ('(', '[', '{'):
                    open_brackets += 1
                    if open_brackets > most_open:
                        most_open = open_brackets
            elif text in (')', ']', '}'):
                open_brackets -= 1
        elif token.type == tokenize.NAME:
            if keyword.iskeyword(token.string) and token.string not in _FLAT_KEYWORDS:
                levels += 1
        elif token.type == tokenize.STRING:
            # Before Python 3.12 an f-string is one token, and whatever
            # nests inside its braces would go uncounted. An f-string is
            # not a literal, so it is refused here instead of after parsing.
            text = token.string
            quote = min(i for i in (text.find("'"), text.find('"')) if i >= 0)
            if 'f' in text[:quote].lower():
                raise ValueError("Query arguments must be literal values")
        elif token.type == _FSTRING_START:
            raise ValueError("Query arguments must be literal values")
    return levels, most_open


def _check_search_is_bounded(method, call):
    """bfs() and dfs() with unique=False visit a vertex again every time
    they reach it, so on a graph with a cycle they only stop at max_depth.
    Without one the query would never return, and would hold the graph's
    query lock and take memory until the server is stopped."""
    given = dict(zip(_SEARCH_PARAMETERS, call.args))
    for keyword in call.keywords:
        given[keyword.arg] = keyword.value

    def value(name, default):
        if name not in given:
            return default
        try:
            return ast.literal_eval(given[name])
        except (ValueError, TypeError, SyntaxError):
            return True  # a function: neither False nor None

    if not value('unique', True) and value('max_depth', None) is None:
        raise ValueError(
            f"{method}() with unique=False needs a max_depth: without one it does not "
            "return on a graph that has a cycle")


def _check_query(tree):
    node = tree.body
    while isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
        method = node.func.attr
        if method not in QUERY_METHODS:
            raise ValueError(f"Disallowed methods: {{{method!r}}}")
        for argument in node.args:
            _check_argument(argument)
        for keyword in node.keywords:
            if keyword.arg is None:
                raise ValueError("Query arguments must be literal values")
            _check_argument(keyword.value)
        if method in _SEARCHES:
            _check_search_is_bounded(method, node)
        node = node.func.value
    if not (isinstance(node, ast.Name) and node.id == "graph"):
        raise ValueError("Query must be a single chain of method calls, such as v('a').out('b').all()")


def compile_query(query_str):
    """Check a Torque query string and return the code to evaluate it with.

    The string has to be one chain of method calls on the graph, starting
    with v() or scan(), every method in QUERY_METHODS and every argument a
    literal (or, for filter, a function that only compares its argument with
    constants). The check is made on the syntax tree, so it does not depend
    on how the query is spelled. Whatever is wrong with a query, the error
    is a ValueError.
    """
    if not isinstance(query_str, str):
        raise ValueError("Query must be a string")
    if len(query_str) > MAX_QUERY_LENGTH:
        raise ValueError(
            f"Query is too long: {len(query_str)} characters (the limit is {MAX_QUERY_LENGTH})")

    query_stripped = query_str.strip()
    if not query_stripped.startswith(QUERY_STARTS):
        raise ValueError(f"Query must start with one of: {list(QUERY_STARTS)}")

    # SECURITY: Block dunder attributes (prevents __globals__, __init__ RCE attacks)
    if '__' in query_str:
        raise ValueError("Query contains forbidden pattern '__'")

    source = "(graph." + query_stripped + "\n)"
    try:
        levels, brackets = _nesting_bound(source)
    except (tokenize.TokenError, SyntaxError) as e:
        raise ValueError(f"Invalid query syntax: {e}")
    if levels > MAX_QUERY_NESTING or brackets > MAX_QUERY_BRACKETS:
        raise ValueError("Invalid query syntax: the query is nested too deeply")

    try:
        tree = ast.parse(source, mode='eval')
        _check_query(tree)
        return compile(tree, '<query>', 'eval')
    except SyntaxError as e:
        raise ValueError(f"Invalid query syntax: {e}")
    except (RecursionError, MemoryError):
        raise ValueError("Invalid query syntax: the query is nested too deeply")


# Global registry of servers by port
_server_registry = {}  # port -> CogDBServer
_registry_lock = threading.Lock()


class ThreadingHTTPServer(ThreadingMixIn, HTTPServer):
    """Thread-per-request HTTP server."""
    daemon_threads = True
    allow_reuse_address = True


class CogDBRequestHandler(BaseHTTPRequestHandler):
    """
    HTTP request handler for CogDB server.
    Supports path-based routing for multiple graphs.
    """
    
    # Suppress default logging
    def log_message(self, format, *args):
        pass
    
    def _send_json(self, data, status=200):
        """Send a JSON response."""
        body = json.dumps(data).encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', len(body))
        self.send_header('Access-Control-Allow-Origin', '*')
        self.end_headers()
        self.wfile.write(body)
    
    def _send_html(self, html, status=200):
        """Send an HTML response."""
        body = html.encode('utf-8')
        self.send_response(status)
        self.send_header('Content-Type', 'text/html; charset=utf-8')
        self.send_header('Content-Length', len(body))
        self.end_headers()
        self.wfile.write(body)
    
    def _read_json_body(self):
        """Read and parse JSON request body."""
        content_length = int(self.headers.get('Content-Length', 0))
        if content_length == 0:
            return None
        body = self.rfile.read(content_length)
        return json.loads(body.decode('utf-8'))
    
    def _get_local_ip(self):
        """The address to show clients for this server: the one it listens
        on, or, when it listens on every interface, this machine's address
        on the network."""
        bound = self.server.server_address[0]
        if bound not in ('0.0.0.0', '', '::'):
            return bound
        try:
            # Create a socket to determine local IP
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(('8.8.8.8', 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except Exception:
            return '127.0.0.1'
    
    def _parse_path(self):
        """Parse the path to extract graph name and action."""
        path = self.path.rstrip('/')
        if path == '' or path == '/':
            return None, 'index'
        
        parts = path.split('/')
        # /graph_name or /graph_name/action
        if len(parts) >= 2:
            graph_name = parts[1]
            action = parts[2] if len(parts) >= 3 else 'status'
            return graph_name, action
        
        return None, 'index'
    
    def _get_share_url(self):
        """Get the share URL from X-Share-Url header (set by relay for remote access)."""
        return self.headers.get('X-Share-Url', '')
    
    def _get_graph_state(self, graph_name):
        """Get the state for a specific graph."""
        graphs = self.server.cog_graphs
        if graph_name not in graphs:
            return None
        return graphs[graph_name]
    
    def do_OPTIONS(self):
        """Handle CORS preflight."""
        self.send_response(200)
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type')
        self.end_headers()
    
    def do_GET(self):
        """Handle GET requests."""
        graph_name, action = self._parse_path()
        
        if action == 'index':
            self._handle_index_page()
        elif graph_name:
            state = self._get_graph_state(graph_name)
            if not state:
                self._send_json({'ok': False, 'error': f'Graph not found: {graph_name}'}, 404)
                return
            
            if action == 'status':
                self._handle_status_page(graph_name, state)
            elif action == 'stats':
                self._handle_stats(graph_name, state)
            else:
                self._send_json({'ok': False, 'error': 'Not found'}, 404)
        else:
            self._send_json({'ok': False, 'error': 'Not found'}, 404)
    
    def do_POST(self):
        """Handle POST requests."""
        graph_name, action = self._parse_path()
        
        if not graph_name:
            self._send_json({'ok': False, 'error': 'Graph name required in path'}, 400)
            return
        
        state = self._get_graph_state(graph_name)
        if not state:
            self._send_json({'ok': False, 'error': f'Graph not found: {graph_name}'}, 404)
            return
        
        if action == 'query':
            self._handle_query(graph_name, state)
        elif action == 'mutate':
            self._handle_mutate(graph_name, state)
        else:
            self._send_json({'ok': False, 'error': 'Not found'}, 404)
    
    def _handle_index_page(self):
        """Render index page listing all available graphs."""
        graphs = self.server.cog_graphs
        start_time = self.server.cog_start_time
        
        # Calculate uptime
        uptime_secs = int(time.time() - start_time)
        hours, remainder = divmod(uptime_secs, 3600)
        minutes, seconds = divmod(remainder, 60)
        uptime_str = f"{hours}h {minutes}m {seconds}s"
        
        # Build graph list HTML
        graph_rows = []
        for name, state in graphs.items():
            try:
                node_count = state['graph'].v().count()
            except Exception:
                node_count = 0
            mode = "rw" if state['writable'] else "ro"
            graph_rows.append(render_graph_row(name, node_count, mode))
        
        graphs_html = ''.join(graph_rows) if graph_rows else '<div style="color: #666;">No graphs registered</div>'
        
        html = render_index_page(
            version=COGDB_VERSION,
            local_ip=self._get_local_ip(),
            port=self.server.server_address[1],
            graphs_html=graphs_html,
            uptime_str=uptime_str,
            share_url=self._get_share_url()
        )
        self._send_html(html)
    
    def _handle_status_page(self, graph_name, state):
        """Render terminal-style status page for a specific graph."""
        graph = state['graph']
        start_time = state['start_time']
        queries_served = state['queries_served']
        last_query_time = state['last_query_time']
        writable = state['writable']
        
        # Calculate uptime
        uptime_secs = int(time.time() - start_time)
        hours, remainder = divmod(uptime_secs, 3600)
        minutes, seconds = divmod(remainder, 60)
        uptime_str = f"{hours}h {minutes}m {seconds}s"
        
        # Get node/edge counts
        try:
            node_count = graph.v().count()
            edge_count = len(graph.all_predicates) if hasattr(graph, 'all_predicates') else 0
        except Exception:
            node_count = 0
            edge_count = 0
        
        # Last query ago
        if last_query_time:
            ago = int(time.time() - last_query_time)
            last_query_str = f"{ago}s ago"
        else:
            last_query_str = "never"
        
        mode_str = "writable" if writable else "read-only"
        
        # Get instance ID
        try:
            instance_id = graph.cog.instance_id if hasattr(graph, 'cog') else 'N/A'
        except Exception:
            instance_id = 'N/A'
        
        html = render_status_page(
            version=COGDB_VERSION,
            local_ip=self._get_local_ip(),
            port=self.server.server_address[1],
            graph_name=graph_name,
            instance_id=instance_id,
            node_count=node_count,
            edge_count=edge_count,
            uptime_str=uptime_str,
            queries_served=queries_served,
            last_query_str=last_query_str,
            mode_str=mode_str,
            share_url=self._get_share_url()
        )
        self._send_html(html)
    
    def _handle_stats(self, graph_name, state):
        """Return JSON statistics for a graph."""
        graph = state['graph']
        start_time = state['start_time']
        
        try:
            node_count = graph.v().count()
        except Exception:
            node_count = 0
        
        edge_count = len(graph.all_predicates) if hasattr(graph, 'all_predicates') else 0
        
        stats = {
            'version': COGDB_VERSION,
            'graph_name': graph_name,
            'nodes': node_count,
            'edges': edge_count,
            'uptime_seconds': int(time.time() - start_time),
            'queries_served': state['queries_served'],
            'writable': state['writable']
        }
        self._send_json(stats)
    
    def _handle_query(self, graph_name, state):
        """Execute a Torque query on a specific graph."""
        try:
            body = self._read_json_body()
            if not body or 'q' not in body:
                self._send_json({'ok': False, 'error': 'Missing query parameter "q"'}, 400)
                return
            
            query_str = body['q']
            graph = state['graph']
            query_lock = state.get('query_lock')
            
            # Execute the query safely with lock for thread safety
            if query_lock:
                with query_lock:
                    result = self._execute_query(graph, query_str)
            else:
                result = self._execute_query(graph, query_str)
            
            # Update stats
            state['queries_served'] += 1
            state['last_query_time'] = time.time()
            
            self._send_json({'ok': True, 'result': result.get('result', result)})
            
        except Exception as e:
            self._send_json({'ok': False, 'error': str(e)}, 400)
    
    def _execute_query(self, graph, query_str):
        """Safely execute a Torque query string."""
        code = compile_query(query_str)

        # Execute in restricted namespace. A query reads: sim() and
        # k_nearest() compare with the embeddings that are stored, and do
        # not fetch one for the client's text and store it.
        with stored_embeddings_only():
            result = eval(code, {"__builtins__": {}}, {"graph": graph})
        
        # Handle different return types
        if isinstance(result, dict):
            return result
        elif isinstance(result, int):
            return {'result': result}
        else:
            return {'result': []}
    
    def _handle_mutate(self, graph_name, state):
        """Handle write operations on a specific graph."""
        if not state['writable']:
            self._send_json({
                'ok': False, 
                'error': 'Write operations disabled. Start server with writable=True'
            }, 403)
            return
        
        try:
            body = self._read_json_body()
            if not body or 'op' not in body:
                self._send_json({'ok': False, 'error': 'Missing "op" parameter'}, 400)
                return
            
            op = body['op']
            args = body.get('args', [])
            graph = state['graph']
            
            if op == 'put':
                if len(args) != 3:
                    self._send_json({'ok': False, 'error': 'put requires [subject, predicate, object]'}, 400)
                    return
                graph.put(args[0], args[1], args[2])
                self._send_json({'ok': True, 'affected': 1})
                
            elif op == 'put_batch':
                if not isinstance(args, list):
                    self._send_json({'ok': False, 'error': 'put_batch requires list of [s,p,o] triples'}, 400)
                    return
                triples = [tuple(t) for t in args]
                graph.put_batch(triples)
                self._send_json({'ok': True, 'affected': len(triples)})
                
            elif op == 'delete':
                if len(args) != 3:
                    self._send_json({'ok': False, 'error': 'delete requires [subject, predicate, object]'}, 400)
                    return
                graph.delete(args[0], args[1], args[2])
                self._send_json({'ok': True, 'affected': 1})
            
            elif op == 'truncate':
                query_lock = state.get('query_lock')
                if query_lock:
                    with query_lock:
                        graph.truncate()
                else:
                    graph.truncate()
                self._send_json({'ok': True, 'message': 'Graph truncated'})
                
            else:
                self._send_json({'ok': False, 'error': f'Unknown operation: {op}'}, 400)
                
        except Exception as e:
            self._send_json({'ok': False, 'error': str(e)}, 400)


class CogDBServer:
    """
    HTTP server wrapper for CogDB Graphs.
    Supports multiple graphs on the same port.
    
    Usage:
        # Graphs register themselves via Graph.serve()
        # This class is used internally
    """
    
    def __init__(self, port=8080, host='127.0.0.1'):
        self.port = port
        self.host = host
        self.server = None
        self.thread = None
        self._running = False
        self._graphs = {}  # graph_name -> state
        self._lock = threading.Lock()
    
    def register_graph(self, graph, writable=False):
        """Register a graph to be served."""
        with self._lock:
            self._graphs[graph.graph_name] = {
                'graph': graph,
                'start_time': time.time(),
                'queries_served': 0,
                'last_query_time': None,
                'writable': writable,
                'query_lock': threading.Lock()  # Per-graph lock for thread-safe queries
            }
            # Update server's graph reference
            if self.server:
                self.server.cog_graphs = self._graphs
    
    def unregister_graph(self, graph_name):
        """Unregister a graph. Returns True if server should shutdown."""
        with self._lock:
            if graph_name in self._graphs:
                del self._graphs[graph_name]
                if self.server:
                    self.server.cog_graphs = self._graphs
            return len(self._graphs) == 0
    
    def has_graph(self, graph_name):
        """Check if a graph is registered."""
        return graph_name in self._graphs
    
    def start(self, blocking=False):
        """Start the HTTP server."""
        if self._running:
            return
        
        self.server = ThreadingHTTPServer((self.host, self.port), CogDBRequestHandler)
        self.server.cog_graphs = self._graphs
        self.server.cog_start_time = time.time()
        
        self._running = True
        
        if blocking:
            try:
                self.server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                self.stop()
        else:
            self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
            self.thread.start()
    
    def stop(self):
        """Stop the HTTP server and release the port."""
        if self.server:
            self.server.shutdown()
            self.server.server_close()
            self.server = None
        self._running = False
        self._graphs.clear()
    
    @property
    def url(self):
        """Get the server URL."""
        return f"http://{self.host}:{self.port}"
    
    @property
    def is_running(self):
        return self._running


def get_or_create_server(port, host='127.0.0.1'):
    """Get existing server on port or create a new one.

    A server that is already running on the port keeps the address it
    listens on, so the caller has to ask for that same address: a graph
    served for this machine only must not end up on a server that another
    graph opened to every interface.
    """
    with _registry_lock:
        if port in _server_registry:
            server = _server_registry[port]
            if server.is_running:
                if server.host != host:
                    raise RuntimeError(
                        f"Port {port} is already served on {server.host} by this process; "
                        f"serve(port={port}, host={server.host!r}) adds this graph to that server.")
                return server, False  # existing server
        
        # Create new server
        server = CogDBServer(port=port, host=host)
        _server_registry[port] = server
        return server, True  # new server


def unregister_from_server(port, graph_name):
    """Unregister a graph from a server. Shuts down server if empty."""
    with _registry_lock:
        if port not in _server_registry:
            return
        
        server = _server_registry[port]
        should_shutdown = server.unregister_graph(graph_name)
        
        if should_shutdown:
            server.stop()
            del _server_registry[port]


def stop_server(port=8080):
    """
    Stop the entire server on a port, unregistering all graphs.
    
    Args:
        port: Port to stop server on (default 8080)
    
    Example:
        from cog.server import stop_server
        stop_server(8080)  # Stops server and all graphs on port 8080
    """
    with _registry_lock:
        if port not in _server_registry:
            return
        
        server = _server_registry[port]
        
        # Clear _server_port on each graph so they can serve again
        for graph_name, state in list(server._graphs.items()):
            graph = state.get('graph')
            if graph and hasattr(graph, '_server_port'):
                graph._server_port = None
        
        server.stop()
        del _server_registry[port]
