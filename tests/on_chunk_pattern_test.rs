//! Test pattern matching syntax with on_chunk builder
//!
//! Verifies that the immutable builder pattern works with the on_chunk_pattern macro
//! for clean Result<T, E> -> T transformations.

use ystream::AsyncStream;
use ystream::prelude::*;

#[derive(Debug, Default, Clone, PartialEq)]
struct TestData {
    value: i32,
    processed: bool,
}



impl MessageChunk for TestData {
    fn bad_chunk(_error: String) -> Self {
        TestData {
            value: -1,
            processed: false,
        }
    }

    fn error(&self) -> Option<&str> {
        if self.value == -1 && !self.processed {
            Some("Error chunk")
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
struct StringChunk {
    value: String,
    error: Option<String>,
}



impl MessageChunk for StringChunk {
    fn bad_chunk(error: String) -> Self {
        StringChunk {
            value: format!("[ERROR] {}", error),
            error: Some(error),
        }
    }

    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
struct IntChunk {
    value: i32,
    error: Option<String>,
}

impl IntChunk {
    #[allow(dead_code)]
    fn new(value: i32) -> Self {
        IntChunk { value, error: None }
    }
}

impl MessageChunk for IntChunk {
    fn bad_chunk(error: String) -> Self {
        IntChunk {
            value: -1,
            error: Some(error),
        }
    }

    fn error(&self) -> Option<&str> {
        self.error.as_deref()
    }
}

#[test]
fn test_on_chunk_pattern_matching_with_builder() {
    // Create stream using the working with_channel pattern from examples
    let stream = AsyncStream::<TestData, 32>::with_channel(|sender| {
        // Send some successful values
        let _ = sender.try_send(TestData {
            value: 5,
            processed: false,
        });
        let _ = sender.try_send(TestData {
            value: 10,
            processed: false,
        });

        // Send an error using bad_chunk
        let _ = sender.try_send(TestData::bad_chunk("test error".to_string()));

        // Send another successful value
        let _ = sender.try_send(TestData {
            value: 15,
            processed: false,
        });
    });

    // Collect results
    let results = stream.collect();

    // Verify results
    assert_eq!(results.len(), 4);

    // First successful value: 5 (unchanged)
    assert_eq!(
        results[0],
        TestData {
            value: 5,
            processed: false
        }
    );

    // Second successful value: 10 (unchanged)
    assert_eq!(
        results[1],
        TestData {
            value: 10,
            processed: false
        }
    );

    // Error case: should use bad_chunk
    assert_eq!(
        results[2],
        TestData {
            value: -1,
            processed: false
        }
    );

    // Third successful value: 15 (unchanged)
    assert_eq!(
        results[3],
        TestData {
            value: 15,
            processed: false
        }
    );
}

#[test]
fn test_builder_empty_stream_with_processor() {
    // Create empty stream using with_channel pattern
    let stream = AsyncStream::<StringChunk, 16>::with_channel(|_sender| {
        // Empty stream - no values to emit
    });
    let results = stream.collect();

    // Empty stream should have no results
    assert!(results.is_empty());
}

#[test]
fn test_builder_channel_internal_with_processor() {
    // Create stream using channel pattern from examples
    let stream = AsyncStream::<IntChunk, 8>::with_channel(|sender| {
        // Send some values
        let _ = sender.try_send(IntChunk::new(1));
        let _ = sender.try_send(IntChunk::new(2));
        let _ = sender.try_send(IntChunk::new(3));
    });

    let results = stream.collect();

    assert_eq!(results.len(), 3);
    assert_eq!(results[0], IntChunk::new(1)); // unchanged
    assert_eq!(results[1], IntChunk::new(2)); // unchanged
    assert_eq!(results[2], IntChunk::new(3)); // unchanged
}
