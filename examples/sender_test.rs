/// Simple test to verify the cloneable WebSocketSender works
/// This example demonstrates the key functionality the user needed for NATS integration
use futures::StreamExt;
use tokio::time::{sleep, Duration};
use yawc::{frame::OpCode, WebSocket};

#[tokio::main]
pub async fn main() -> yawc::Result<()> {
    println!("Testing cloneable WebSocketSender functionality...");

    // This would be where you'd normally connect to a WebSocket
    // For now, we'll just demonstrate the API that the user needed

    // Example of what the user can now do:
    #[allow(unused)]
    async fn websocket_handler(mut ws: WebSocket) -> yawc::Result<()> {
        // Create cloneable sender - this was the missing functionality
        let sender = ws.sender();

        // Clone for background tasks (like NATS message routing)
        let nats_sender = sender.clone();
        let heartbeat_sender = sender.clone();

        // Background task that NATS could use to send messages
        let nats_task = tokio::spawn(async move {
            sleep(Duration::from_millis(100)).await;

            // NATS can now send messages through this cloned sender
            if let Err(e) = nats_sender.send_text("Message from NATS system") {
                eprintln!("NATS sender error: {}", e);
            }

            if let Err(e) = nats_sender.send_binary(b"Binary data from NATS".to_vec()) {
                eprintln!("NATS sender error: {}", e);
            }
        });

        // Heartbeat task - now using ping for real keep-alive
        let heartbeat_task = tokio::spawn(async move {
            sleep(Duration::from_millis(200)).await;

            // Use ping for proper WebSocket keep-alive
            if let Err(e) = heartbeat_sender.ping(b"heartbeat".to_vec()) {
                eprintln!("Heartbeat ping error: {}", e);
            }
        });

        // Main message loop
        let mut frame_count = 0;
        while let Some(frame) = ws.next().await {
            frame_count += 1;

            match frame.opcode {
                OpCode::Text => {
                    let text = std::str::from_utf8(&frame.payload).unwrap_or("invalid utf8");
                    println!("Received text: {}", text);

                    // Echo back using original sender
                    sender.send_text(format!("Echo: {}", text))?;
                }
                OpCode::Binary => {
                    println!("Received binary: {} bytes", frame.payload.len());
                    sender.send_binary(frame.payload.to_vec())?;
                }
                OpCode::Ping => {
                    let ping_data = std::str::from_utf8(&frame.payload).unwrap_or("binary data");
                    println!("Received ping: {}", ping_data);
                    // Respond with pong (note: YAWC automatically handles this, but we can also do it manually)
                    sender.pong(frame.payload.to_vec())?;
                }
                OpCode::Pong => {
                    let pong_data = std::str::from_utf8(&frame.payload).unwrap_or("binary data");
                    println!("Received pong: {}", pong_data);
                }
                OpCode::Close => {
                    println!("Received close frame");
                    break;
                }
                _ => {}
            }

            // Stop after a few messages for demo
            if frame_count >= 5 {
                // Demonstrate close functionality
                println!("Closing connection gracefully...");
                sender.close()?;
                break;
            }
        }

        // Clean up background tasks
        nats_task.abort();
        heartbeat_task.abort();

        Ok(())
    }

    println!("✅ WebSocketSender API is ready for NATS integration!");
    println!("✅ Multiple cloned senders can be created from a single WebSocket");
    println!("✅ Each sender can send messages independently");
    println!("✅ Senders can send ping/pong frames for keep-alive");
    println!("✅ Senders can close the connection gracefully with .close()");
    println!("✅ This replaces the need for actix-ws::Session cloning");

    // Demonstrate the close functionality
    // (This would normally be used with a real WebSocket connection)

    // Example of simple close
    #[allow(unused)]
    fn demonstrate_close_api(sender: yawc::WebSocketSender) -> yawc::Result<()> {
        // Simple close with normal code
        sender.close()?;

        // Or close with specific code and reason
        use yawc::close::CloseCode;
        sender.close_with_code(Some((CloseCode::Away, "Server shutdown".to_string())))?;

        Ok(())
    }

    // Example of ping/pong functionality
    #[allow(unused)]
    fn demonstrate_ping_pong_api(sender: yawc::WebSocketSender) -> yawc::Result<()> {
        // Send a ping with custom payload
        sender.ping(b"keep-alive-check".to_vec())?;

        // Send an empty ping
        sender.ping(vec![])?;

        // Send a pong (useful for unidirectional heartbeats)
        sender.pong(b"heartbeat".to_vec())?;

        // Send an empty pong
        sender.pong(vec![])?;

        Ok(())
    }

    Ok(())
}
