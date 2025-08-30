/// YAWC WebSocket Integration Example for Actix-Web
///
/// This example demonstrates how to use YAWC's WebSocket implementation with actix-web.
///
/// Key features demonstrated:
/// - WebSocket upgrade using ActixIncomingUpgrade extractor
/// - Compression support with configurable levels
/// - Send trait compatibility (WebSocket can be moved across tasks)
/// - Bi-directional message handling (text and binary)
/// - HTML test interface for easy testing
///
/// The WebSocket type implements Send, making it suitable for use in async tasks
/// and compatible with actix-web's concurrency model.
use actix_web::{web, App, Error, HttpResponse, HttpServer};
use futures::StreamExt;
use yawc::{frame::OpCode, ActixIncomingUpgrade, CompressionLevel, Options};

#[cfg(feature = "logging")]
use log::{debug, error, info, warn};

async fn index() -> HttpResponse {
    let html = r#"
<!DOCTYPE html>
<html>
<head>
    <title>WebSocket Test - YAWC Actix Example</title>
    <style>
        body { font-family: Arial, sans-serif; margin: 40px; }
        button { margin: 5px; padding: 10px; }
        #messages { border: 1px solid #ccc; height: 300px; overflow-y: scroll; padding: 10px; margin-top: 10px; }
        .message { margin: 2px 0; }
        .sent { color: blue; }
        .received { color: green; }
        .status { color: orange; }
        .error { color: red; }
    </style>
</head>
<body>
    <h1>WebSocket Test - YAWC Actix Example</h1>
    <div>
        <button onclick="connect()">Connect</button>
        <button onclick="sendText()">Send Text</button>
        <button onclick="sendBinary()">Send Binary</button>
        <button onclick="disconnect()">Disconnect</button>
        <button onclick="clearMessages()">Clear Messages</button>
    </div>
    <div>
        <h3>Messages:</h3>
        <div id="messages"></div>
    </div>

    <script>
        let socket = null;
        
        function log(message, className = '') {
            const div = document.createElement('div');
            div.className = 'message ' + className;
            div.textContent = new Date().toLocaleTimeString() + ': ' + message;
            const messages = document.getElementById('messages');
            messages.appendChild(div);
            messages.scrollTop = messages.scrollHeight;
        }
        
        function connect() {
            if (socket) {
                log('Already connected', 'status');
                return;
            }
            
            log('Connecting to WebSocket...', 'status');
            socket = new WebSocket('ws://127.0.0.1:3000/ws');
            
            socket.onopen = function(event) {
                log('Connected to WebSocket server', 'status');
            };
            
            socket.onmessage = function(event) {
                log('Received: ' + event.data, 'received');
            };
            
            socket.onclose = function(event) {
                log('Connection closed (code: ' + event.code + ')', 'status');
                socket = null;
            };
            
            socket.onerror = function(error) {
                log('Error: ' + error, 'error');
            };
        }
        
        function sendText() {
            if (!socket) {
                log('Not connected', 'error');
                return;
            }
            // Send a larger, more compressible message
            const repeatableText = 'This is a test message that repeats many times to demonstrate compression effectiveness. ';
            const message = repeatableText.repeat(20) + 'Time: ' + new Date().toISOString();
            socket.send(message);
            log('Sent text (' + message.length + ' chars): ' + message.substring(0, 100) + '...', 'sent');
        }
        
        function sendBinary() {
            if (!socket) {
                log('Not connected', 'error');
                return;
            }
            // Create a larger binary payload with repeating pattern
            const pattern = new Uint8Array([72, 101, 108, 108, 111, 32, 87, 111, 114, 108, 100, 33]); // "Hello World!"
            const data = new Uint8Array(pattern.length * 50); // Repeat pattern 50 times
            for (let i = 0; i < 50; i++) {
                data.set(pattern, i * pattern.length);
            }
            socket.send(data);
            log('Sent binary data (' + data.length + ' bytes): repeating pattern', 'sent');
        }
        
        function disconnect() {
            if (socket) {
                socket.close();
                log('Disconnecting...', 'status');
            }
        }
        
        function clearMessages() {
            document.getElementById('messages').innerHTML = '';
        }
    </script>
</body>
</html>
    "#;

    HttpResponse::Ok()
        .content_type("text/html; charset=utf-8")
        .body(html)
}

async fn ws_handler(ws: ActixIncomingUpgrade) -> Result<HttpResponse, Error> {
    #[cfg(feature = "logging")]
    info!("WebSocket upgrade request received");

    let options = Options::default().with_compression_level(CompressionLevel::best());

    #[cfg(feature = "logging")]
    debug!(
        "WebSocket options configured with compression level: {:?}",
        CompressionLevel::best()
    );

    let (response, mut socket) = ws.upgrade(options).unwrap();

    #[cfg(feature = "logging")]
    {
        info!("WebSocket handshake completed successfully");
        // Try to extract compression info from the socket
        debug!("WebSocket connection established with compression support");
    }

    // Spawn a new task to handle the WebSocket connection.
    // This demonstrates that WebSocket implements Send - it can be moved
    // across task boundaries, which is essential for actix-web integration.
    actix_web::rt::spawn(async move {
        #[cfg(feature = "logging")]
        debug!("WebSocket connection handler task started");

        // Create a cloneable sender for background tasks
        let sender = socket.sender();

        // Clone the sender for a background heartbeat task
        let heartbeat_sender = sender.clone();
        let heartbeat_task = actix_web::rt::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(30));
            loop {
                interval.tick().await;
                if heartbeat_sender.send_text("heartbeat").is_err() {
                    #[cfg(feature = "logging")]
                    debug!("Heartbeat sender disconnected, stopping heartbeat task");
                    break;
                }
                #[cfg(feature = "logging")]
                debug!("Sent heartbeat message via cloned sender");
            }
        });

        // Clone the sender for another background task (stats)
        let stats_sender = sender.clone();
        let mut frame_count = 0u64;
        let stats_task = actix_web::rt::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(60));
            let mut total_frames = 0u64;
            loop {
                interval.tick().await;
                total_frames += 100; // Simulate frame counting
                let stats_msg = format!("Stats: {} frames processed", total_frames);
                if stats_sender.send_text(stats_msg).is_err() {
                    #[cfg(feature = "logging")]
                    debug!("Stats sender disconnected, stopping stats task");
                    break;
                }
                #[cfg(feature = "logging")]
                debug!("Sent stats update via cloned sender");
            }
        });

        // Main message handling loop
        while let Some(frame) = socket.next().await {
            frame_count += 1;

            #[cfg(feature = "logging")]
            debug!(
                "Received frame #{}: opcode={:?}, payload_len={}",
                frame_count,
                frame.opcode,
                frame.payload.len()
            );

            match frame.opcode {
                OpCode::Text => {
                    #[cfg(feature = "logging")]
                    debug!("Processing text frame, echoing back with compression");

                    // Echo using the original sender (demonstrating both approaches work)
                    if let Err(e) = sender
                        .send_text(std::str::from_utf8(&frame.payload).unwrap_or("invalid utf8"))
                    {
                        #[cfg(feature = "logging")]
                        error!("Failed to send text frame via sender: {:?}", e);
                        break;
                    }
                }
                OpCode::Binary => {
                    #[cfg(feature = "logging")]
                    debug!("Processing binary frame, echoing back with compression");

                    // Echo using the original sender
                    if let Err(e) = sender.send_binary(frame.payload.to_vec()) {
                        #[cfg(feature = "logging")]
                        error!("Failed to send binary frame via sender: {:?}", e);
                        break;
                    }
                }
                OpCode::Close => {
                    #[cfg(feature = "logging")]
                    info!("Received close frame, terminating connection");
                    break;
                }
                OpCode::Ping => {
                    #[cfg(feature = "logging")]
                    debug!("Received ping frame");
                }
                OpCode::Pong => {
                    #[cfg(feature = "logging")]
                    debug!("Received pong frame");
                }
                _ => {
                    #[cfg(feature = "logging")]
                    warn!("Received unexpected frame type: {:?}", frame.opcode);
                }
            }
        }

        #[cfg(feature = "logging")]
        info!(
            "WebSocket connection closed, processed {} frames total",
            frame_count
        );

        // Clean up background tasks
        heartbeat_task.abort();
        stats_task.abort();
    });

    Ok(response)
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    #[cfg(feature = "logging")]
    {
        env_logger::init();
        info!("Starting WebSocket server with logging enabled");
    }

    #[cfg(feature = "logging")]
    info!("Server binding to 127.0.0.1:3000");

    HttpServer::new(|| {
        #[cfg(feature = "logging")]
        debug!("Creating new HttpServer instance");

        App::new()
            .route("/", web::get().to(index))
            .route("/ws", web::get().to(ws_handler))
    })
    .bind(("127.0.0.1", 3000))?
    .run()
    .await
}
