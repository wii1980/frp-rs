#!/bin/bash

cargo check --workspace && \
	cargo test --workspace && \
	cargo clippy --workspace
