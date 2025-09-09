# YStream - Zero-Allocation Streaming Primitives

[![Crates.io](https://img.shields.io/crates/v/ystream.svg)](https://crates.io/crates/ystream)
[![Documentation](https://docs.rs/ystream/badge.svg)](https://docs.rs/ystream)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](LICENSE-MIT)

Zero-allocation streaming primitives for async data processing. Provides core streaming types and utilities with crossbeam-based concurrency.

## 🔧 MessageChunk Trait

All stream types must implement the `MessageChunk` trait for proper error handling. This trait enables the streams-only architecture without `Result<T, E>`.

### Required Methods

```rust
use ystream::prelude::*;

#[derive(Debug, Clone, Default)]
struct HttpChunk {
    data: String,
    chunk_id: usize,
    is_error: bool,
}

impl MessageChunk for HttpChunk {
    /// Create an error chunk from an error message
    fn bad_chunk(error: String) -> Self {
        Self {
            data: format!("ERROR: {}", error),
            chunk_id: 0,
            is_error: true,
        }
    }

    /// Return error message if this is an error chunk
    fn error(&self) -> Option<&str> {
        if self.is_error {
            Some(&self.data)
        } else {
            None
        }
    }

    /// Optional: Check if this chunk represents an error
    fn is_error(&self) -> bool {
        self.is_error
    }
}
```

### Common Implementation Patterns

**Pattern 1: Error field approach**
```rust
#[derive(Debug, Clone, Default)]
struct ApiResponse {
    data: Vec<String>,
    error_message: Option<String>,
}

impl MessageChunk for ApiResponse {
    fn bad_chunk(error: String) -> Self {
        Self {
            data: vec![],
            error_message: Some(error),
        }
    }

    fn error(&self) -> Option<&str> {
        self.error_message.as_deref()
    }
    // is_error() defaults to self.error().is_some()
}
```

**Pattern 2: Status field approach**
```rust
#[derive(Debug, Clone, Default)]
struct TaskResult {
    task_id: usize,
    result: String,
    status: String,
}

impl MessageChunk for TaskResult {
    fn bad_chunk(error: String) -> Self {
        Self {
            task_id: 0,
            result: format!("ERROR: {}", error),
            status: "failed".to_string(),
        }
    }

    fn is_error(&self) -> bool {
        self.status == "failed"
    }

    fn error(&self) -> Option<&str> {
        if self.is_error() {
            Some(&self.result)
        } else {
            None
        }
    }
}
```

## 🏗️ Core Streaming Patterns

YStream provides multiple patterns for different use cases. Choose based on your needs:

### Pattern Decision Guide

| Use Case | Pattern | Example |
|----------|---------|---------|
| Simple streaming | `with_channel` | HTTP responses, file processing |
| Error handling | `builder().on_chunk()` | JSON parsing, validation |
| Background work | `spawn_stream` | Compute-heavy operations |
| Single result | `spawn_task` | One-time calculations |

### Real-World Examples

**HTTP Streaming** (from `with_channel_pattern.rs`):
```rust
let response_stream = AsyncStream::<HttpChunk, 1024>::with_channel(move |sender| {
    println!("📡 Producer thread: Starting HTTP response streaming...");
    
    for (i, chunk_data) in response_data.into_iter().enumerate() {
        println!("📤 Producer: Sending chunk {}: {}", i + 1, chunk_data.trim());
        std::thread::sleep(std::time::Duration::from_millis(100)); // Simulate network delay
        
        let http_chunk = HttpChunk {
            data: chunk_data.to_string(),
            chunk_id: i + 1,
            is_error: false,
        };
        emit!(sender, http_chunk);
    }
    
    println!("✅ Producer: All chunks sent!");
});

// Collect all results
let chunks: Vec<HttpChunk> = response_stream.collect();
```

**JSON Parsing with Error Recovery** (from `on_chunk_pattern.rs`):
```rust
let parse_stream = AsyncStream::<LogEntry, 1024>::builder()
    .on_chunk(|result: Result<LogEntry, String>| -> LogEntry {
        match result {
            Ok(entry) => {
                println!("✅ LOG on_chunk: Parsed entry - {} {}", entry.level, entry.message);
                entry
            }
            Err(error) => {
                println!("❌ LOG on_chunk: Parse error - {}", error);
                LogEntry::bad_chunk(error)
            }
        }
    })
    .with_channel(move |sender| {
        println!("📝 Processing log lines...");
        for (i, line) in log_lines.into_iter().enumerate() {
            println!("🔍 Processing log line {}: {}", i + 1, 
                if line.len() > 50 { format!("{}...", &line[..50]) } else { line.to_string() });
            let parse_result = parse_log_line(line);
            if sender.send_result(parse_result).is_err() {
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        println!("🏁 Log processing completed");
    });
```

**Background Processing** (from `spawn_task_pattern.rs`):
```rust
// Single computation
let computation = spawn_task(|| {
    println!("   ⚙️  Background computation started...");
    std::thread::sleep(std::time::Duration::from_millis(300));
    
    let result = "Computed result: 42";
    println!("   ✅ Computation complete: {}", result);
    result.to_string()
});
let result = computation.collect().expect("Task completed");

// Streaming computation
let task_stream = spawn_stream(move |sender| {
    println!("   ⚙️  Background streaming task started...");
    
    for i in 1..=4 {
        println!("   🔄 Processing task #{}", i);
        std::thread::sleep(std::time::Duration::from_millis(200));
        
        let task_result = TaskResult {
            task_id: i,
            result: format!("Task {} completed successfully", i),
            status: "completed".to_string(),
        };
        
        println!("   ✅ Task #{} done", i);
        emit!(sender, task_result);
    }
    
    println!("   🎯 All streaming tasks complete!");
});
```

## 🚀 Quick Start

Add to your `Cargo.toml`:
```toml
[dependencies]
ystream = "0.1.0"
```

### Choose Your Pattern

#### Pattern 1: with_channel (Most Common)
**Best for**: Simple producer/consumer, direct streaming

```rust
use ystream::prelude::*;

#[derive(Debug, Clone, Default)]
struct HttpChunk {
    data: String,
    chunk_id: usize,
    is_error: bool,
}

impl MessageChunk for HttpChunk {
    fn bad_chunk(error: String) -> Self {
        Self {
            data: format!("ERROR: {}", error),
            chunk_id: 0,
            is_error: true,
        }
    }

    fn error(&self) -> Option<&str> {
        if self.is_error {
            Some(&self.data)
        } else {
            None
        }
    }

    fn is_error(&self) -> bool {
        self.is_error
    }
}

fn main() {
    // Real HTTP streaming example from examples/
    let response_data = vec![
        "HTTP/1.1 200 OK\\r\\n",
        "Content-Type: application/json\\r\\n",
        "Content-Length: 58\\r\\n",
        "\\r\\n",
        "{\\\"status\\\": \\\"success\\\", \\\"data\\\": \\\"streaming response\\\"}",
    ];

    let http_stream = AsyncStream::<HttpChunk, 1024>::with_channel(move |sender| {
        for (i, chunk_data) in response_data.into_iter().enumerate() {
            let http_chunk = HttpChunk {
                data: chunk_data.to_string(),
                chunk_id: i + 1,
                is_error: false,
            };
            emit!(sender, http_chunk);
        }
    });

    // Collect all results
    let chunks: Vec<HttpChunk> = http_stream.collect();
    println!("Received {} chunks", chunks.len());
}
```

#### Pattern 2: Builder with on_chunk (Custom Error Handling)
**Best for**: Result unwrapping, custom error processing

```rust
use ystream::prelude::*;

// JSON parsing with error recovery from examples/
let parse_stream = AsyncStream::<ParsedData, 1024>::builder()
    .on_chunk(|result: Result<ParsedData, String>| -> ParsedData {
        match result {
            Ok(data) => {
                println!("✅ Successfully parsed: {} from {}", data.name, data.city);
                data
            }
            Err(error) => {
                eprintln!("🔥 JSON parsing error: {}", error);
                eprintln!("🛠️  Creating error chunk...");
                ParsedData::bad_chunk(error)
            }
        }
    })
    .with_channel(move |sender| {
        for (i, json_str) in json_inputs.into_iter().enumerate() {
            println!("📝 Parsing JSON {}: {}", i + 1, 
                if json_str.len() > 40 { format!("{}...", &json_str[..40]) } else { json_str.to_string() });
            
            // Send Result<T, E> - on_chunk converts to T
            match serde_json::from_str::<ParsedData>(json_str) {
                Ok(parsed_data) => {
                    emit!(sender, parsed_data);
                }
                Err(parse_error) => {
                    let error_msg = format!("Failed to parse JSON {}: {}", i + 1, parse_error);
                    emit!(sender, ParsedData::bad_chunk(error_msg));
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    });
```

#### Pattern 3: Background Tasks
**Best for**: Compute-heavy or long-running operations

```rust
// Single computation
let task = spawn_task(|| {
    // Expensive computation
    std::thread::sleep(std::time::Duration::from_millis(300));
    "Computed result: 42".to_string()
});
let result = task.collect().expect("Task completed");

// Streaming computation  
let stream = spawn_stream(|sender| {
    for i in 1..=100 {
        let result = format!("Processing item {}", i);
        emit!(sender, TaskResult {
            task_id: i,
            result,
            status: "completed".to_string(),
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
});
```

### Collection Methods

```rust
// collect() - Gets ALL values (including errors)
let all_results: Vec<MyData> = stream.collect();

// collect_or_else() - Gets good values OR handles first error
let good_results: Vec<MyData> = stream.collect_or_else(|error_chunk| {
    println!("🚨 collect_or_else detected first error chunk: {}", 
        error_chunk.error().unwrap_or("Unknown error"));
    println!("🛑 Entering error recovery mode instead of collecting...");
    error_chunk.clone() // Return error chunk to stop collection
});
```

## 📋 Pattern Examples

### 1. Builder Pattern
**Primary usage pattern with custom error handling**
```bash
cargo run --example on_chunk_pattern
```
[View Example](examples/on_chunk_pattern.rs)

### 2. Task Spawning Patterns
**Background computation with `spawn_task` and `spawn_stream`**
```bash
cargo run --example spawn_task_pattern
```
[View Example](examples/spawn_task_pattern.rs)

### 3. Channel Pattern
**Producer/consumer setup with `with_channel`**
```bash
cargo run --example with_channel_pattern
```
[View Example](examples/with_channel_pattern.rs)

### 4. Emit Macro Pattern
**Ergonomic streaming with the `emit!` macro**
```bash
cargo run --example emit_macro_pattern
```
[View Example](examples/emit_macro_pattern.rs)

### 5. Error Recovery Pattern
**Graceful error handling with `collect_or_else`**
```bash
cargo run --example collect_or_else_pattern
```
[View Example](examples/collect_or_else_pattern.rs)

### 6. Collection Pattern
**Comprehensive result gathering with `collect`**
```bash
cargo run --example collect_pattern
```
[View Example](examples/collect_pattern.rs)

## 🏛️ Architecture Principles

### Streams-Only Architecture
- **No `Result<T, E>` in streams** - errors handled via `on_chunk` patterns or `MessageChunk::bad_chunk()`
- **`emit!()` macro** - Ergonomic streaming with graceful receiver drop handling
- **Zero-allocation streaming** with const-generic capacities  
- **Crossbeam primitives** for lock-free concurrency
- **No external async runtimes** - pure fluent-ai ecosystem

### The emit! Macro
The `emit!()` macro is the primary way to send data in streams:

```rust
// Gracefully handles receiver drops - no error handling needed
emit!(sender, my_data);

// Equivalent to sender.try_send(my_data).ok() but cleaner

// Real-world usage from examples:
emit!(sender, SystemEvent::new("INFO", "System started", "kernel"));
emit!(sender, HttpChunk { data: response.to_string(), chunk_id: 1, is_error: false });
emit!(sender, TaskResult::bad_chunk("Processing failed".to_string()));
```

### Type Safety
- **`MessageChunk` trait** ensures proper error handling
- **Const-generic capacities** for compile-time optimization
- **No `async_trait`** - native async/await only

### Performance
- **Lock-free queues** with `crossbeam::ArrayQueue`
- **Zero-copy streaming** where possible
- **Minimal allocations** with pre-sized buffers

## 📚 Core Types

### `AsyncStream<T, CAP>`
The primary streaming type with const-generic capacity.

### `AsyncStreamBuilder<T, CAP>`
Builder for creating streams with custom error handling.

### `AsyncTask<T>`
Single-value async computation result.

### `AsyncStreamSender<T, CAP>`
Send-side of a stream channel.

## 🔧 Key Functions

### Stream Creation
- `AsyncStream::with_channel()` - Direct channel creation (most common)
- `AsyncStream::builder()` - Create builder for custom error handling
- `spawn_stream()` - Spawn streaming background task
- `spawn_task()` - Spawn single-value background task

### Consumption
- `.collect()` - Collect all values including errors (blocking)
- `.collect_or_else()` - Collect good values or handle first error (blocking)
- `.into_iter()` - Convert to iterator
- `.try_next()` - Non-blocking pop
- `.next().await` - Async pop (requires async context)

## 🎯 Real-World Usage

This library is used extensively throughout the fluent-ai ecosystem:

- **Provider clients** (OpenAI, Anthropic, Mistral) - 200+ usage sites
- **Memory SDK** - Cognitive memory operations - 150+ usage sites
- **Workflow engine** - Step chaining and parallel execution - 300+ usage sites
- **Embedding providers** - Local and remote inference - 100+ usage sites
- **HTTP3 client** - Streaming response processing - 200+ usage sites

**Total: 987+ real-world usage sites across the fluent-ai codebase**

## 🔍 Advanced Patterns

### Chained Processing
```rust
// From with_channel_pattern.rs example
let processed_stream = AsyncStream::<HttpChunk, 1024>::with_channel(move |processed_sender| {
    println!("⚙️  Processing thread: Transforming chunks...");
    
    for (i, chunk) in chunks.into_iter().enumerate() {
        let processed_chunk = HttpChunk {
            data: format!("PROCESSED[{}]: {}", i + 1, chunk.data.trim()),
            chunk_id: i + 1,
            is_error: false,
        };
        
        println!("🔧 Processing: {}", processed_chunk.data);
        emit!(processed_sender, processed_chunk);
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    
    println!("✅ Processing complete!");
});
```

### Error Recovery
```rust
// From collect_or_else_pattern.rs example
let safe_stream = AsyncStream::<ParsedData, 1024>::builder()
    .on_chunk(|result: Result<ParsedData, String>| -> ParsedData {
        match result {
            Ok(data) => {
                println!("✅ Successfully parsed: {} from {}", data.name, data.city);
                data
            }
            Err(error) => {
                eprintln!("🔥 JSON parsing error: {}", error);
                eprintln!("🛠️  Creating error chunk...");
                ParsedData::bad_chunk(error)
            }
        }
    })
    .with_channel(move |sender| {
        // Producer logic that might fail
        for (i, json_str) in json_inputs.into_iter().enumerate() {
            match serde_json::from_str::<ParsedData>(json_str) {
                Ok(parsed_data) => emit!(sender, parsed_data),
                Err(parse_error) => {
                    let error_msg = format!("Failed to parse JSON {}: {}", i + 1, parse_error);
                    emit!(sender, ParsedData::bad_chunk(error_msg));
                }
            }
        }
    });
```

### Custom Capacities
```rust
// High-throughput streaming
let stream = AsyncStream::<Data, 4096>::with_channel(|sender| {
    // High-volume producer
    for i in 0..10000 {
        emit!(sender, Data::new(i));
    }
});

// Low-latency streaming
let stream = AsyncStream::<Data, 64>::with_channel(|sender| {
    // Low-latency producer with smaller buffer
    for data in realtime_data {
        emit!(sender, data);
    }
});
```

## 📖 Documentation

- [API Documentation](https://docs.rs/ystream)
- [Examples](examples/)
- [Contributing Guidelines](CONTRIBUTING.md)
- [Changelog](CHANGELOG.md)

## 📄 License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or http://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or http://opensource.org/licenses/MIT)

at your option.

## 🤝 Contributing

We welcome contributions! Please see our [Contributing Guidelines](CONTRIBUTING.md) for details.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.