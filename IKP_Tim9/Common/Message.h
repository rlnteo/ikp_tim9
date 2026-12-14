#pragma once

#include <stdint.h>

// Predstavlja jedan element ulančane liste poruka.
struct Message
{
    uint32_t sequenceNumber; // Redni broj poruke.
    uint32_t size;           // Velicina u bajtovima.
    char* data;              // Sadrzaj poruke.
    Message* next;           // Sljedeca poruka.
};