#pragma once

#include <stdint.h>

/* Fixture values and their scaled products fit in int64_t. Multiplication
 * preserves negative coordinates without shifting a signed value. */
static inline int64_t test_scaled(int64_t value, unsigned int shift)
{
    return value * (int64_t)(1ULL << shift);
}
