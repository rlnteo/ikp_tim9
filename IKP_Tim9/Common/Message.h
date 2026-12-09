#pragma once

#include <stdint.h>

struct Message
{
    uint32_t sequenceNumber;
    uint32_t size;
    char* data;
    Message* next;
};