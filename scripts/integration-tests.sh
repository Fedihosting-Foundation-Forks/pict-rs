#!/usr/bin/env bash

# This file exists to help run integration tests in a way that doesn't eat all your RAM.

set -xe

export RUSTFLAGS='--cfg tokio_unstable --cfg system_deps' 

for testFile in $(ls tests/*.rs)
do
  testFile=${testFile#tests/}
  testFile=${testFile%.rs}
  cargo test --test $testFile
done
