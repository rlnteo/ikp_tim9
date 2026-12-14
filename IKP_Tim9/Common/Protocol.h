#pragma once

#include <stdint.h>
#include <stddef.h>

constexpr size_t PROTOCOL_QUEUE_NAME_SIZE = 32;
constexpr size_t PROTOCOL_HEADER_SIZE = 44;

constexpr uint32_t PROTOCOL_MAX_PAYLOAD =
100 * 1024;

constexpr uint32_t PROTOCOL_WINDOW_SIZE = 64;

// Tipovi poruka mreznog protokola.
enum MessageType : uint32_t
{
    MSG_ATTACH = 1,
    MSG_ATTACH_OK = 2,
    MSG_ATTACH_ERROR = 3,

    MSG_SEND = 4,
    MSG_SEND_OK = 5,
    MSG_SEND_ERROR = 6,

    MSG_DATA = 7,
    MSG_ACK = 8,

    MSG_DELIVER = 9,
    MSG_PROCESS_ACK = 10,

    MSG_HELLO = 11,
    MSG_QUEUE_LIST = 12,
    MSG_DETACH = 13,
    MSG_RECEIVE = 14,
    MSG_RECEIVE_EMPTY = 15,
    MSG_PROCESS_ACK_OK = 16,
    MSG_PROCESS_ACK_ERROR = 17
};

// Zaglavlje paketa fiksne velicine 44 bajta.
struct ProtocolHeader
{
    uint32_t type;
    uint32_t sequenceNumber;
    uint32_t payloadSize;

    char queueName[PROTOCOL_QUEUE_NAME_SIZE];
};

// Provjera velicine zaglavlja pri kompajliranju.
static_assert(
    sizeof(ProtocolHeader) == PROTOCOL_HEADER_SIZE,
    "Invalid protocol header size"
    );

// Provjerava da li je tip poruke podrzan.
bool IsValidMessageType(uint32_t type);

// Provjerava osnovnu ispravnost zaglavlja.
bool ValidateHeader(const ProtocolHeader* header);

// Pretvara zaglavlje u mrezni format.
// buffer mora imati najmanje 44 bajta.
// Vraca true ako je serijalizacija uspjesna.
bool SerializeHeader(
    const ProtocolHeader* header,
    unsigned char* buffer
);

// Pretvara 44 bajta iz mreznog formata u zaglavlje.
// Vraca true ako je deserijalizacija uspjesna.
bool DeserializeHeader(
    const unsigned char* buffer,
    ProtocolHeader* header
);