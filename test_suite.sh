#!/bin/bash

# Comprehensive test script for YAWC WebSocket librarysuccess "All clippy checks passed"

echo ""
echo "🧪 Running tests..."cript runs all tests including Autobahn protocol compliance tests

set -e

echo "🚀 YAWC WebSocket Library Test Suite"
echo "=================================="

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

success() {
    echo -e "${GREEN}✓ $1${NC}"
}

warning() {
    echo -e "${YELLOW}⚠ $1${NC}"
}

error() {
    echo -e "${RED}✗ $1${NC}"
}

# Check if running in CI
if [ "${CI:-false}" = "true" ]; then
    echo "Running in CI environment"
else
    echo "Running in local development environment"
fi

echo ""
echo "📋 Running basic checks..."

# Check formatting
echo "Checking code formatting..."
if cargo fmt -- --check; then
    success "Code formatting is correct"
else
    error "Code formatting issues found. Run 'cargo fmt' to fix."
    exit 1
fi

# Run clippy
echo "Running clippy lints..."
echo "  Checking with default features..."
if ! cargo clippy --all-targets -- -D warnings; then
    error "Clippy warnings found with default features"
    exit 1
fi

echo "  Checking with actix features..."
if ! cargo clippy --all-targets --features actix -- -D warnings; then
    error "Clippy warnings found with actix features"
    exit 1
fi

echo "  Checking with axum features..."
if ! cargo clippy --all-targets --features axum -- -D warnings; then
    error "Clippy warnings found with axum features"
    exit 1
fi

success "All clippy checks passed"

echo ""
echo "🔨 Building all targets..."

# Build with different feature combinations
echo "  Building with default features..."
if ! cargo build --all-targets; then
    error "Build failed with default features"
    exit 1
fi

echo "  Building with actix features..."
if ! cargo build --all-targets --features actix; then
    error "Build failed with actix features"
    exit 1
fi

echo "  Building with axum features..."
if ! cargo build --all-targets --features axum; then
    error "Build failed with axum features"
    exit 1
fi

success "All builds successful"

echo ""
echo "🧪 Running tests..."

# Run tests with different feature combinations
echo "  Testing with default features..."
if ! cargo test --lib --tests; then
    error "Tests failed with default features"
    exit 1
fi

echo "  Testing with actix features..."
if ! cargo test --lib --tests --features actix; then
    error "Tests failed with actix features"
    exit 1
fi

echo "  Testing with axum features..."
if ! cargo test --lib --tests --features axum; then
    error "Tests failed with axum features"
    exit 1
fi

success "All tests passed"

echo ""
echo "📦 Building examples..."

# Build key examples with correct features
echo "  Building actix example..."
if ! cargo build --release --example actix --features actix,logging; then
    error "Failed to build actix example"
    exit 1
fi

echo "  Building axum example..."
if ! cargo build --release --example axum --features axum; then
    error "Failed to build axum example"
    exit 1
fi

echo "  Building client examples..."
if ! cargo build --release --example client --features reqwest; then
    error "Failed to build client example"
    exit 1
fi

if ! cargo build --release --example autobahn_client --features reqwest; then
    error "Failed to build autobahn_client example"
    exit 1
fi

success "All examples built successfully"

echo ""
echo "🌐 Running Autobahn Protocol Compliance Tests..."

# Check if Autobahn is available
if command -v wstest &> /dev/null; then
    echo "Autobahn testsuite found, running protocol compliance tests..."
    
    # Run Autobahn client tests
    echo "Starting Autobahn server for client testing..."
    wstest -m fuzzingserver -s examples/nodejs/autobahn/fuzzingserver.json &
    SERVER_PID=$!
    sleep 3
    
    echo "Running YAWC client against Autobahn server..."
    if cargo run --release --example autobahn_client --features reqwest; then
        success "Autobahn client tests passed"
    else
        error "Autobahn client tests failed"
        kill $SERVER_PID 2>/dev/null || true
        exit 1
    fi
    
    kill $SERVER_PID 2>/dev/null || true
    sleep 1
    
    # Run Autobahn server tests
    echo "Starting YAWC server for Autobahn testing..."
    cargo run --release --example echo_server --features axum &
    SERVER_PID=$!
    sleep 3
    
    echo "Running Autobahn client against YAWC server..."
    if wstest -m fuzzingclient -s examples/nodejs/autobahn/fuzzingclient.json; then
        success "Autobahn server tests passed"
    else
        error "Autobahn server tests failed"
        kill $SERVER_PID 2>/dev/null || true
        exit 1
    fi
    
    kill $SERVER_PID 2>/dev/null || true
    
else
    warning "Autobahn testsuite not found. Install with: pip install autobahntestsuite"
    echo "Skipping protocol compliance tests..."
fi

echo ""
echo "🔍 Running integration tests..."

# Check if Node.js is available for integration tests
if command -v node &> /dev/null; then
    cd examples/nodejs
    
    # Install dependencies if needed
    if [ ! -d "node_modules" ]; then
        echo "Installing Node.js dependencies..."
        npm install
    fi
    
    # Start actix server for compression testing
    echo "Starting actix server for compression testing..."
    cargo run --release --example actix --features "actix,logging" &
    SERVER_PID=$!
    sleep 3
    
    echo "Running compression verification test..."
    if node ws_compression_test.js; then
        success "Compression integration test passed"
    else
        error "Compression integration test failed"
        kill $SERVER_PID 2>/dev/null || true
        exit 1
    fi
    
    kill $SERVER_PID 2>/dev/null || true
    cd ../..
    
else
    warning "Node.js not found. Skipping integration tests."
fi

echo ""
echo "🎉 All tests completed successfully!"
echo ""
echo "Summary:"
echo "✅ Code formatting and linting"
echo "✅ Build with all features" 
echo "✅ Unit tests"
echo "✅ Example builds"

if command -v wstest &> /dev/null; then
    echo "✅ Autobahn protocol compliance"
else
    echo "⚠️  Autobahn tests skipped (install autobahntestsuite)"
fi

if command -v node &> /dev/null; then
    echo "✅ Integration tests"
else
    echo "⚠️  Integration tests skipped (install Node.js)"
fi

echo ""
success "🚀 YAWC is ready for production use!"

if [ "${CI:-false}" != "true" ]; then
    echo ""
    echo "To run Autobahn tests locally:"
    echo "  pip install autobahntestsuite"
    echo "  ./test_suite.sh"
fi
