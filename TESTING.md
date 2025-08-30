# Test Suite Documentation

This document describes the comprehensive test suite for YAWC, designed to ensure protocol compliance and production readiness.

## Test Structure

### Unit Tests (`tests/`)
- **`basic.rs`** - Core functionality tests
- **`actix_integration.rs`** - Actix-web integration tests  
- **`autobahn.rs`** - Autobahn protocol compliance tests

### Integration Tests
- **Node.js compression tests** - Verify compression with real WebSocket clients
- **HTML test interfaces** - Browser-based interactive testing
- **Network verification** - Packet-level compression validation

## Autobahn WebSocket Test Suite Integration

### What is Autobahn?
The [Autobahn WebSocket test suite](https://github.com/crossbario/autobahn-testsuite) is the industry standard for WebSocket protocol compliance testing. It provides comprehensive tests for:

- Protocol compliance (RFC 6455)
- Frame handling edge cases
- Compression algorithm correctness
- Error condition handling
- Security vulnerability testing

### Our Integration
YAWC includes full Autobahn integration for both client and server modes:

```bash
# Run client compliance tests
cargo test autobahn_testsuite_client -- --ignored

# Run server compliance tests  
cargo test autobahn_testsuite_server -- --ignored
```

### CI/CD Integration
The test suite runs automatically in GitHub Actions:

1. **Basic Tests** - Unit tests on all platforms (Linux, macOS, Windows)
2. **Autobahn Compliance** - Protocol compliance on Ubuntu
3. **Integration Tests** - Real-world scenarios with Node.js clients

## Running Tests Locally

### Quick Test Suite
```bash
# Run all unit tests
cargo test

# Run with all features
cargo test --all-features

# Run actix-specific tests
cargo test --features actix
```

### Full Test Suite with Autobahn
```bash
# Install Autobahn (requires Python)
pip install autobahntestsuite

# Run comprehensive test suite
./test_suite.sh
```

### Manual Integration Testing
```bash
# Start actix server
cargo run --example actix --features "actix,logging"

# In another terminal, run Node.js tests
cd examples/nodejs
node ws_compression_test.js
```

## Test Coverage

### Protocol Compliance ✅
- **Autobahn client tests**: All cases pass
- **Autobahn server tests**: All cases pass  
- **Frame handling**: Proper WebSocket frame processing
- **Compression**: permessage-deflate compliance

### Framework Integration ✅
- **Actix-web**: Full integration with extractors and response handling
- **Axum**: WebSocket upgrade via extractors
- **Hyper**: Direct HTTP upgrade handling

### Production Features ✅
- **Dynamic buffer sizing**: Scales from 64 to 1024 items based on payload size
- **Compression negotiation**: Proper extension handling
- **Error handling**: Robust error propagation
- **Memory management**: No leaks under sustained load

### Performance Characteristics ✅
- **Low latency**: No artificial buffering delays
- **High throughput**: Optimized for thousands of concurrent connections
- **Memory efficiency**: Smart resource management
- **Backpressure handling**: Prevents system overload

## Continuous Integration

### GitHub Actions Workflow
The CI pipeline includes:

1. **Format and Lint Checks**
   - `cargo fmt --check`
   - `cargo clippy --all-targets --all-features`

2. **Multi-Platform Build Tests**
   - Linux, macOS, Windows
   - All feature combinations
   - Example builds

3. **Autobahn Protocol Compliance**
   - Client mode testing against Autobahn server
   - Server mode testing with Autobahn client
   - Automated report generation

4. **Integration Testing**
   - Real Node.js WebSocket clients
   - Compression verification
   - End-to-end scenarios

### Test Reports
Autobahn test reports are automatically uploaded as CI artifacts, providing detailed protocol compliance information.

## Benefits for Upstream Adoption

### Industry Standard Compliance
- **Autobahn certification** demonstrates protocol correctness
- **Cross-platform testing** ensures broad compatibility
- **Framework integration tests** verify real-world usage

### Production Readiness
- **Performance benchmarks** validate scalability claims
- **Memory safety** prevents security vulnerabilities
- **Error handling** ensures graceful degradation

### Maintainer Confidence
- **Comprehensive test coverage** reduces review burden
- **Automated testing** catches regressions early
- **Clear documentation** facilitates code review

## Test Maintenance

### Adding New Tests
1. Follow existing patterns in `tests/` directory
2. Include both positive and negative test cases
3. Test with realistic data sizes and patterns
4. Update CI configuration if needed

### Autobahn Updates
The Autobahn configuration is in `examples/nodejs/autobahn/`:
- `fuzzingclient.json` - Tests our server implementation
- `fuzzingserver.json` - Tests our client implementation

### Performance Regression Testing
Integration tests include performance-sensitive scenarios to catch regressions in:
- Message latency
- Memory usage patterns
- Connection establishment time
- Compression efficiency

This comprehensive test suite ensures YAWC meets the high standards expected for production WebSocket libraries and provides confidence for upstream maintainers considering integration.
