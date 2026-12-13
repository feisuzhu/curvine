// Copyright 2025 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#[macro_use]
mod macros;

pub mod common;
pub mod runtime;
pub mod sync;

pub use curvine_core_error::{CommonError, CommonResult};

pub fn thread_name() -> String {
    std::thread::current()
        .name()
        .unwrap_or("unknown")
        .to_string()
}

/// True when `CURVINE_TRACE_OPS` is set: enables the per-operation segment
/// timings used to profile the FUSE handlers on a live mount.
pub fn trace_ops() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("CURVINE_TRACE_OPS").is_some_and(|v| v != "0"))
}

/// Microseconds since the epoch, for the per-operation timelines printed when
/// `CURVINE_TRACE_OPS` is set.
pub fn now_us() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_micros())
        .unwrap_or(0)
}
