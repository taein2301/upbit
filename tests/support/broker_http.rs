//! Local scripted HTTP peer. Check the request line, headers and body fragments in order.
use serde_json::Value;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
    thread::{JoinHandle, spawn},
};

pub struct Reply {
    pub request: &'static str,
    pub contains: &'static [&'static str],
    pub status: u16,
    pub headers: &'static str,
    pub body: Value,
}
impl Reply {
    pub fn ok(request: &'static str, body: Value) -> Self {
        Self {
            request,
            contains: &[],
            status: 200,
            headers: "",
            body,
        }
    }
}
pub fn server(script: Vec<Reply>) -> (String, JoinHandle<()>) {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", socket.local_addr().unwrap());
    let thread = spawn(move || {
        for step in script {
            let (mut stream, _) = socket.accept().unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            assert_eq!(request.trim_end(), format!("{} HTTP/1.1", step.request));
            let mut size = 0;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert!(!line.is_empty());
                if line == "\r\n" {
                    break;
                }
                if let Some((_, value)) = line.to_ascii_lowercase().split_once("content-length:") {
                    size = value.trim().parse().unwrap();
                }
                request.push_str(&line);
            }
            let mut body = vec![0u8; size];
            reader.read_exact(&mut body).unwrap();
            request.push_str(std::str::from_utf8(&body).unwrap());
            for expected in step.contains {
                assert!(
                    request.contains(expected),
                    "expected {expected} in test request"
                );
            }
            let json = step.body.to_string();
            write!(stream,"HTTP/1.1 {} Reply\r\n{}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json}",step.status,step.headers,json.len()).unwrap();
        }
    });
    (base, thread)
}
