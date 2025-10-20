use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write, BufReader, BufRead};
use std::net::{TcpListener, TcpStream, SocketAddr};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant};

// Configuration constants
const DEFAULT_PORT: u16 = 8080;
const THREAD_POOL_SIZE: usize = 16;
const MAX_REQUEST_SIZE: usize = 8192;
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

// HTTP Status codes
#[derive(Clone, Copy)]
enum StatusCode {
    Ok = 200,
    BadRequest = 400,
    NotFound = 404,
    MethodNotAllowed = 405,
    RequestTimeout = 408,
    PayloadTooLarge = 413,
    InternalServerError = 500,
}

impl StatusCode {
    fn reason_phrase(&self) -> &'static str {
        match self {
            StatusCode::Ok => "OK",
            StatusCode::BadRequest => "Bad Request",
            StatusCode::NotFound => "Not Found",
            StatusCode::MethodNotAllowed => "Method Not Allowed",
            StatusCode::RequestTimeout => "Request Timeout",
            StatusCode::PayloadTooLarge => "Payload Too Large",
            StatusCode::InternalServerError => "Internal Server Error",
        }
    }
}

// HTTP Request structure
#[derive(Debug)]
struct Request {
    method: String,
    path: String,
    version: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

// HTTP Response builder
struct Response {
    status: StatusCode,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

impl Response {
    fn new(status: StatusCode) -> Self {
        let mut headers = HashMap::new();
        headers.insert("Server".to_string(), "RustServer/1.0".to_string());
        headers.insert("Connection".to_string(), "keep-alive".to_string());
        
        Response {
            status,
            headers,
            body: Vec::new(),
        }
    }

    fn header(mut self, key: String, value: String) -> Self {
        self.headers.insert(key, value);
        self
    }

    fn body(mut self, content: Vec<u8>) -> Self {
        self.body = content;
        self.headers.insert("Content-Length".to_string(), self.body.len().to_string());
        self
    }

    fn to_bytes(&self) -> Vec<u8> {
        let status_line = format!(
            "HTTP/1.1 {} {}\r\n",
            self.status as u16,
            self.status.reason_phrase()
        );

        let mut response = status_line.into_bytes();
        
        for (key, value) in &self.headers {
            response.extend_from_slice(format!("{}: {}\r\n", key, value).as_bytes());
        }
        
        response.extend_from_slice(b"\r\n");
        response.extend_from_slice(&self.body);
        
        response
    }
}

// Router for handling different paths
type Handler = Arc<dyn Fn(&Request) -> Response + Send + Sync>;

struct Router {
    routes: HashMap<String, HashMap<String, Handler>>,
    static_dir: Option<String>,
}

impl Router {
    fn new() -> Self {
        Router {
            routes: HashMap::new(),
            static_dir: None,
        }
    }

    fn add_route(&mut self, method: &str, path: &str, handler: Handler) {
        self.routes
            .entry(method.to_uppercase())
            .or_insert_with(HashMap::new)
            .insert(path.to_string(), handler);
    }

    fn set_static_dir(&mut self, dir: String) {
        self.static_dir = Some(dir);
    }

    fn route(&self, req: &Request) -> Response {
        if let Some(method_routes) = self.routes.get(&req.method) {
            if let Some(handler) = method_routes.get(&req.path) {
                return handler(req);
            }
        }

        // Try to serve static files
        if let Some(ref static_dir) = self.static_dir {
            if let Ok(content) = self.serve_static_file(static_dir, &req.path) {
                return content;
            }
        }

        Response::new(StatusCode::NotFound)
            .header("Content-Type".to_string(), "text/html".to_string())
            .body(b"<h1>404 Not Found</h1>".to_vec())
    }

    fn serve_static_file(&self, static_dir: &str, path: &str) -> Result<Response, ()> {
        let safe_path = path.trim_start_matches('/');
        let file_path = format!("{}/{}", static_dir, safe_path);
        
        // Security: prevent directory traversal
        if file_path.contains("..") {
            return Err(());
        }

        let content = fs::read(&file_path).map_err(|_| ())?;
        let content_type = Self::guess_content_type(&file_path);

        Ok(Response::new(StatusCode::Ok)
            .header("Content-Type".to_string(), content_type)
            .body(content))
    }

    fn guess_content_type(path: &str) -> String {
        if path.ends_with(".html") {
            "text/html".to_string()
        } else if path.ends_with(".css") {
            "text/css".to_string()
        } else if path.ends_with(".js") {
            "application/javascript".to_string()
        } else if path.ends_with(".json") {
            "application/json".to_string()
        } else if path.ends_with(".png") {
            "image/png".to_string()
        } else if path.ends_with(".jpg") || path.ends_with(".jpeg") {
            "image/jpeg".to_string()
        } else {
            "application/octet-stream".to_string()
        }
    }
}

// Thread pool for handling connections
struct ThreadPool {
    workers: Vec<Worker>,
    sender: mpsc::Sender<Job>,
}

type Job = Box<dyn FnOnce() + Send + 'static>;

impl ThreadPool {
    fn new(size: usize) -> ThreadPool {
        let (sender, receiver) = mpsc::channel();
        let receiver = Arc::new(Mutex::new(receiver));
        let mut workers = Vec::with_capacity(size);

        for id in 0..size {
            workers.push(Worker::new(id, Arc::clone(&receiver)));
        }

        ThreadPool { workers, sender }
    }

    fn execute<F>(&self, f: F)
    where
        F: FnOnce() + Send + 'static,
    {
        let job = Box::new(f);
        self.sender.send(job).unwrap();
    }
}

struct Worker {
    id: usize,
    thread: Option<thread::JoinHandle<()>>,
}

impl Worker {
    fn new(id: usize, receiver: Arc<Mutex<mpsc::Receiver<Job>>>) -> Worker {
        let thread = thread::spawn(move || loop {
            let job = receiver.lock().unwrap().recv();

            match job {
                Ok(job) => {
                    job();
                }
                Err(_) => {
                    break;
                }
            }
        });

        Worker {
            id,
            thread: Some(thread),
        }
    }
}

#[derive(Clone)]
struct ServerStats {
    total_requests: Arc<Mutex<u64>>,
    active_connections: Arc<Mutex<u32>>,
}

impl ServerStats {
    fn new() -> Self {
        ServerStats {
            total_requests: Arc::new(Mutex::new(0)),
            active_connections: Arc::new(Mutex::new(0)),
        }
    }

    fn increment_requests(&self) {
        let mut count = self.total_requests.lock().unwrap();
        *count += 1;
    }

    fn increment_connections(&self) {
        let mut count = self.active_connections.lock().unwrap();
        *count += 1;
    }

    fn decrement_connections(&self) {
        let mut count = self.active_connections.lock().unwrap();
        *count -= 1;
    }

    fn get_stats(&self) -> (u64, u32) {
        let requests = *self.total_requests.lock().unwrap();
        let connections = *self.active_connections.lock().unwrap();
        (requests, connections)
    }
}

pub struct Server {
    router: Arc<Router>,
    stats: ServerStats,
    port: u16,
}

impl Server {
    pub fn new(port: u16) -> Self {
        Server {
            router: Arc::new(Router::new()),
            stats: ServerStats::new(),
            port,
        }
    }

    pub fn add_route<F>(&mut self, method: &str, path: &str, handler: F)
    where
        F: Fn(&Request) -> Response + Send + Sync + 'static,
    {
        let router = Arc::get_mut(&mut self.router).unwrap();
        router.add_route(method, path, Arc::new(handler));
    }

    pub fn set_static_dir(&mut self, dir: String) {
        let router = Arc::get_mut(&mut self.router).unwrap();
        router.set_static_dir(dir);
    }

    pub fn listen(self) -> std::io::Result<()> {
        let addr = format!("127.0.0.1:{}", self.port);
        let listener = TcpListener::bind(&addr)?;
        let pool = ThreadPool::new(THREAD_POOL_SIZE);

        println!("🚀 Server listening on http://{}", addr);
        println!("📊 Thread pool size: {}", THREAD_POOL_SIZE);
        println!("⚡ Ready to handle connections...\n");

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let router = Arc::clone(&self.router);
                    let stats = self.stats.clone();

                    pool.execute(move || {
                        if let Err(e) = Self::handle_connection(stream, router, stats) {
                            eprintln!("Connection error: {}", e);
                        }
                    });
                }
                Err(e) => {
                    eprintln!("Connection failed: {}", e);
                }
            }
        }

        Ok(())
    }

    fn handle_connection(
        mut stream: TcpStream,
        router: Arc<Router>,
        stats: ServerStats,
    ) -> std::io::Result<()> {
        stats.increment_connections();
        stream.set_read_timeout(Some(CONNECTION_TIMEOUT))?;
        stream.set_write_timeout(Some(CONNECTION_TIMEOUT))?;

        let peer_addr = stream.peer_addr()?;
        let start = Instant::now();

        loop {
            match Self::parse_request(&mut stream) {
                Ok(Some(request)) => {
                    stats.increment_requests();
                    
                    let method = request.method.clone();
                    let path = request.path.clone();
                    
                    let response = router.route(&request);
                    let response_bytes = response.to_bytes();

                    if let Err(e) = stream.write_all(&response_bytes) {
                        eprintln!("Failed to write response: {}", e);
                        break;
                    }

                    let duration = start.elapsed();
                    println!(
                        "{} {} {} - {} bytes - {:.2}ms",
                        peer_addr,
                        method,
                        path,
                        response_bytes.len(),
                        duration.as_secs_f64() * 1000.0
                    );

                    // Check for keep-alive
                    if let Some(connection) = request.headers.get("connection") {
                        if connection.to_lowercase() != "keep-alive" {
                            break;
                        }
                    } else {
                        break;
                    }

                    // Keep-alive timeout
                    if start.elapsed() > KEEP_ALIVE_TIMEOUT {
                        break;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    eprintln!("Request parsing error: {}", e);
                    let response = Response::new(StatusCode::BadRequest)
                        .body(b"Bad Request".to_vec());
                    let _ = stream.write_all(&response.to_bytes());
                    break;
                }
            }
        }

        stats.decrement_connections();
        Ok(())
    }

    fn parse_request(stream: &mut TcpStream) -> std::io::Result<Option<Request>> {
        let mut reader = BufReader::new(stream);
        let mut request_line = String::new();
        
        // Read request line with timeout handling
        match reader.read_line(&mut request_line) {
            Ok(0) => return Ok(None), // Connection closed
            Ok(_) => {},
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "Request timeout",
                ));
            }
            Err(e) => return Err(e),
        }

        let parts: Vec<&str> = request_line.trim().split_whitespace().collect();
        if parts.len() != 3 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "Invalid request line",
            ));
        }

        let method = parts[0].to_string();
        let path = parts[1].to_string();
        let version = parts[2].to_string();

        // Parse headers
        let mut headers = HashMap::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line)?;
            
            if line == "\r\n" || line == "\n" {
                break;
            }

            if let Some(colon_pos) = line.find(':') {
                let key = line[..colon_pos].trim().to_lowercase();
                let value = line[colon_pos + 1..].trim().to_string();
                headers.insert(key, value);
            }
        }

        let mut body = Vec::new();
        if let Some(content_length) = headers.get("content-length") {
            if let Ok(length) = content_length.parse::<usize>() {
                if length > MAX_REQUEST_SIZE {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "Payload too large",
                    ));
                }
                
                body.resize(length, 0);
                reader.read_exact(&mut body)?;
            }
        }

        Ok(Some(Request {
            method,
            path,
            version,
            headers,
            body,
        }))
    }
}


fn main() {
    let mut server = Server::new(DEFAULT_PORT);

    server.add_route("GET", "/", |_req| {
        Response::new(StatusCode::Ok)
            .header("Content-Type".to_string(), "text/html".to_string())
            .body(
                b"<html>
                    <head><title>Rust Web Server</title></head>
                    <body>
                        <h1>Web Server Test</h1>
                        <p>This server is built from scratch with Rust!</p>
                        <ul>
                            <li><a href=\"/about\">About</a></li>
                            <li><a href=\"/health\">Health Check</a></li>
                        </ul>
                    </body>
                </html>"
                    .to_vec(),
            )
    });

    server.add_route("GET", "/about", |_req| {
        Response::new(StatusCode::Ok)
            .header("Content-Type".to_string(), "text/html".to_string())
            .body(
                b"<html>
                    <body>
                        <h1>About This Server</h1>
                        <p>A high-performance web server built with Rust featuring:</p>
                        <ul>
                            <li>Thread pool with 16 workers</li>
                            <li>HTTP/1.1 with keep-alive support</li>
                            <li>Request routing and static file serving</li>
                            <li>Connection management and timeouts</li>
                        </ul>
                        <a href=\"/\">Back to Home</a>
                    </body>
                </html>"
                    .to_vec(),
            )
    });

    server.add_route("GET", "/health", |_req| {
        Response::new(StatusCode::Ok)
            .header("Content-Type".to_string(), "application/json".to_string())
            .body(b"{\"status\":\"healthy\",\"version\":\"1.0.0\"}".to_vec())
    });


    server.add_route("POST", "/api/echo", |req| {
        Response::new(StatusCode::Ok)
            .header("Content-Type".to_string(), "application/json".to_string())
            .body(req.body.clone())
    });



    if let Err(e) = server.listen() {
        eprintln!("Server error: {}", e);
    }
}