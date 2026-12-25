#pragma once

#include <stddef.h>
#include <stdint.h>

/* libFuzzer resolves these external names and supplies mutable arguments. */
int LLVMFuzzerInitialize(int *argc, char ***argv);
int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size);
