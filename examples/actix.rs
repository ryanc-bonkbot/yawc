use actix_web::{web, App, Error, HttpResponse, HttpServer};
use futures::{SinkExt, StreamExt};
use yawc::{
    frame::{FrameView, OpCode},
    CompressionLevel, IncomingUpgrade, Options,
};

async fn ws_handler(ws: IncomingUpgrade) -> Result<HttpResponse, Error> {
    let options = Options::default().with_compression_level(CompressionLevel::best());
    let (response, mut socket) = ws.upgrade(options).unwrap();

    actix_web::rt::spawn(async move {
        while let Some(frame) = socket.next().await {
            match frame.opcode {
                OpCode::Text => {
                    let _ = socket.send(FrameView::text(frame.payload)).await;
                }
                OpCode::Binary => {
                    let _ = socket.send(FrameView::binary(frame.payload)).await;
                }
                _ => {}
            }
        }
    });

    Ok(response)
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    HttpServer::new(|| App::new().route("/ws", web::get().to(ws_handler)))
        .bind(("127.0.0.1", 3000))?
        .run()
        .await
}
