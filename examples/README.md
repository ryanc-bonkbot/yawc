# YAWC Examples

This directory contains various examples demonstrating how to use the YAWC WebSocket library with different Rust web frameworks and scenarios.

## Rust Examples

### Web Framework Integrations
- **`actix.rs`** - Complete actix-web integration with compression and HTML test interface
- **`axum.rs`** - Axum framework integration example
- **`axum_proxy/`** - Complex axum-based WebSocket proxy implementation

### Client Examples  
- **`client.rs`** - Basic WebSocket client implementation
- **`autobahn_client.rs`** - Client for Autobahn WebSocket test suite compliance
- **`custom_dns.rs`** - WebSocket client with custom DNS resolution

### Server Examples
- **`echo_server.rs`** - Simple echo server using hyper
- **`proxy.rs`** - WebSocket proxy server implementation

## Running Examples

### Actix Web Example (Recommended)
```bash
# Run with compression and logging
cargo run --example actix --features "actix,logging"

# Then open http://127.0.0.1:3000 in your browser
```

### Axum Example
```bash
cargo run --example axum --features axum
```

### Basic Echo Server
```bash
cargo run --example echo_server --features hyper
```

### WebSocket Client
```bash
cargo run --example client --features hyper
```

## Testing and Development Tools

### Node.js Testing Tools
The `nodejs/` directory contains JavaScript-based testing tools, HTML test pages, and utilities for:

- **Compression verification** - Scripts to test and verify WebSocket compression
- **Autobahn test suite** - Protocol compliance testing
- **Interactive browser testing** - HTML pages for manual testing
- **Network monitoring** - Tools for analyzing WebSocket traffic

See [`nodejs/README.md`](nodejs/README.md) for detailed information about the testing tools.

## Features Demonstrated

### Core Features
- ✅ **WebSocket Upgrade Handling** - Proper HTTP to WebSocket upgrade
- ✅ **Bidirectional Communication** - Send and receive messages
- ✅ **Multiple Frameworks** - Works with actix-web, axum, and hyper
- ✅ **Error Handling** - Robust error handling patterns

### Advanced Features  
- ✅ **Compression Support** - Per-message deflate compression
- ✅ **Production Optimization** - Scalable for thousands of connections
- ✅ **Protocol Compliance** - Passes Autobahn test suite
- ✅ **Logging Integration** - Comprehensive logging support

### Performance Features
- ✅ **Dynamic Buffer Sizing** - Adaptive buffering for optimal performance  
- ✅ **Low Latency** - No artificial message delays
- ✅ **High Throughput** - Optimized for concurrent connections
- ✅ **Memory Efficient** - Smart resource management

## Quick Start

1. **Choose your framework**: Start with `actix.rs` for a full-featured example
2. **Enable features**: Use `--features "actix,logging"` for comprehensive functionality  
3. **Test compression**: Use the tools in `nodejs/` to verify compression is working
4. **Build your application**: Adapt the examples to your specific use case

## Framework-Specific Notes

### Actix Web
- Uses `IncomingUpgrade` extractor pattern
- Supports all YAWC features including compression
- Production-ready with optimized buffering

### Axum  
- Clean async handler pattern
- WebSocket upgrade via axum extractors
- Good for modern async Rust applications

### Hyper
- Lower-level control over HTTP handling
- Direct access to upgraded connections
- Suitable for custom server implementations

## Contributing

When adding new examples:
1. Follow the existing naming convention
2. Include comprehensive error handling  
3. Add documentation comments
4. Consider adding corresponding test tools in `nodejs/`
