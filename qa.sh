#!/bin/bash

cargo check --workspace && \
	cargo build --workspace && \
	cargo clippy --workspace && \
	cargo test --workspace -- --ignored --nocapture
