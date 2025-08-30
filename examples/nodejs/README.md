# Node.js Examples and Testing Tools

This directory contains Node.js-based examples, test files, and verification tools for the YAWC WebSocket library.

## Contents

### Test Files
- `ws_compression_test.js` - Node.js script for testing WebSocket compression
- `test_actix.html` - HTML test page for the actix WebSocket example
- `test_logging.html` - HTML test page with logging features
- `verify_compression.sh` - Shell script for verifying compression with tcpdump

### Autobahn Test Suite
The `autobahn/` directory contains configuration and test files for the Autobahn WebSocket test suite:

- `fuzzingclient.json` - Configuration for Autobahn client testing
- `fuzzingserver.json` - Configuration for Autobahn server testing  
- `client-test.js` - Node.js client implementation for Autobahn tests
- `server-test.js` - Node.js server implementation for Autobahn tests
- `.gitignore` - Git ignore rules for Autobahn test outputs

### Package Management
- `package.json` - Node.js dependencies and scripts
- `package-lock.json` - Locked dependency versions
- `node_modules/` - Installed Node.js packages

## Usage

### Running Compression Tests
```bash
cd examples/nodejs
node ws_compression_test.js
```

### Running Verification Script
```bash
cd examples/nodejs
./verify_compression.sh
```

### Autobahn Testing
```bash
cd examples/nodejs/autobahn
# Follow Autobahn test suite documentation
```

### Serving HTML Test Pages
You can serve the HTML test pages using any local web server, for example:
```bash
cd examples/nodejs
python3 -m http.server 8000
# Then open http://localhost:8000/test_actix.html
```

## Notes

These tools are primarily used for:
- Testing WebSocket compression functionality
- Verifying protocol compliance via Autobahn
- Interactive testing through HTML interfaces
- Network-level verification with packet capture

The Rust examples in the parent `examples/` directory demonstrate actual usage of the YAWC library.
