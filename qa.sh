#!/bin/bash

cargo check --workspace && \
	cargo clippy --workspace && \
	cargo build --workspace