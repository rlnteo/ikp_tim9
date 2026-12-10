#include "../Common/ProtocolIO.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>
#include <thread>

#define TEST_PORT 5502

ProtocolHeader CreateTestHeader()
{
    ProtocolHeader header = {};

    header.type = MSG_DATA;
    header.sequenceNumber = 1;
    header.payloadSize = 5;

    strcpy_s(header.queueName, "Q1");

    return header;
}

// TEST 1 - Velicina zaglavlja
void TestHeaderSize()
{
    assert(sizeof(ProtocolHeader) == 44);

    printf("Test 1 - Header size: PASSED\n");
}

// TEST 2 - Tipovi poruka
void TestMessageTypes()
{
    for (uint32_t i = MSG_ATTACH; i <= MSG_DETACH; i++)
    {
        assert(IsValidMessageType(i));
    }

    assert(!IsValidMessageType(0));
    assert(!IsValidMessageType(100));

    printf("Test 2 - Message types: PASSED\n");
}

// TEST 3 - Validacija zaglavlja
void TestValidation()
{
    ProtocolHeader header = CreateTestHeader();

    assert(ValidateHeader(&header));
    assert(!ValidateHeader(nullptr));

    header.type = 100;
    assert(!ValidateHeader(&header));

    header = CreateTestHeader();

    header.payloadSize = PROTOCOL_MAX_PAYLOAD + 1;
    assert(!ValidateHeader(&header));

    header = CreateTestHeader();

    memset(header.queueName, 'A', 32);
    assert(!ValidateHeader(&header));

    header = CreateTestHeader();

    header.queueName[0] = '\0';
    assert(!ValidateHeader(&header));

    printf("Test 3 - Header validation: PASSED\n");
}

// TEST 4 - Serijalizacija
void TestSerialization()
{
    ProtocolHeader header = CreateTestHeader();

    unsigned char buffer[PROTOCOL_HEADER_SIZE] = {};

    assert(SerializeHeader(&header, buffer));

    assert(buffer[0] == 0);
    assert(buffer[1] == 0);
    assert(buffer[2] == 0);
    assert(buffer[3] == MSG_DATA);

    assert(buffer[7] == 1);
    assert(buffer[11] == 5);

    assert(buffer[12] == 'Q');
    assert(buffer[13] == '1');
    assert(buffer[14] == '\0');

    printf("Test 4 - Serialization: PASSED\n");
}

// TEST 5 - Deserijalizacija
void TestDeserialization()
{
    ProtocolHeader original = CreateTestHeader();
    ProtocolHeader decoded = {};

    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    assert(SerializeHeader(&original, buffer));

    assert(DeserializeHeader(buffer, &decoded));

    assert(decoded.type == original.type);

    assert(decoded.sequenceNumber ==
        original.sequenceNumber);

    assert(decoded.payloadSize ==
        original.payloadSize);

    assert(strcmp(
        decoded.queueName,
        original.queueName
    ) == 0);

    printf("Test 5 - Deserialization: PASSED\n");
}

// TEST 6 - Neispravno mrezno zaglavlje
void TestInvalidPacket()
{
    ProtocolHeader header = CreateTestHeader();

    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    assert(SerializeHeader(&header, buffer));

    buffer[3] = 255;

    ProtocolHeader decoded = {};

    assert(!DeserializeHeader(buffer, &decoded));

    printf("Test 6 - Invalid packet: PASSED\n");
}

// TEST 7 - Maksimalna velicina poruke
void TestMaxPayload()
{
    ProtocolHeader header = CreateTestHeader();

    header.payloadSize = PROTOCOL_MAX_PAYLOAD;

    assert(ValidateHeader(&header));

    header.payloadSize++;

    assert(!ValidateHeader(&header));

    printf("Test 7 - Maximum payload: PASSED\n");
}

// TEST 8 - Maksimalna duzina naziva
void TestQueueName()
{
    ProtocolHeader header = CreateTestHeader();

    memset(header.queueName, 'A', 31);
    header.queueName[31] = '\0';

    assert(ValidateHeader(&header));

    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    assert(SerializeHeader(&header, buffer));

    ProtocolHeader decoded = {};

    assert(DeserializeHeader(buffer, &decoded));

    assert(strlen(decoded.queueName) == 31);

    printf("Test 8 - Queue name length: PASSED\n");
}

// TEST 9 - Stvarni TCP prenos
void TestNetworkTransfer()
{
    SOCKET listener = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    assert(listener != INVALID_SOCKET);

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(TEST_PORT);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    assert(bind(
        listener,
        reinterpret_cast<sockaddr*>(&address),
        sizeof(address)
    ) != SOCKET_ERROR);

    assert(listen(listener, 1) != SOCKET_ERROR);

    // Serverska nit
    std::thread server([listener]()
        {
            SOCKET client = accept(
                listener,
                nullptr,
                nullptr
            );

            assert(client != INVALID_SOCKET);

            ProtocolHeader received = {};

            assert(ReceiveHeader(client, &received));

            assert(received.type == MSG_DATA);
            assert(received.sequenceNumber == 1);
            assert(received.payloadSize == 5);
            assert(strcmp(received.queueName, "Q1") == 0);

            char payload[5];

            assert(ReceivePayload(
                client,
                &received,
                payload,
                sizeof(payload)
            ));

            assert(memcmp(payload, "Hello", 5) == 0);

            ProtocolHeader ack = {};

            ack.type = MSG_ACK;
            ack.sequenceNumber = 1;
            ack.payloadSize = 0;

            strcpy_s(ack.queueName, "Q1");

            assert(SendPacket(client, &ack, nullptr));

            closesocket(client);
        });

    // Klijentski dio
    SOCKET client = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    assert(client != INVALID_SOCKET);

    assert(connect(
        client,
        reinterpret_cast<sockaddr*>(&address),
        sizeof(address)
    ) != SOCKET_ERROR);

    ProtocolHeader header = CreateTestHeader();

    assert(SendPacket(client, &header, "Hello"));

    ProtocolHeader ack = {};

    assert(ReceiveHeader(client, &ack));

    assert(ack.type == MSG_ACK);
    assert(ack.sequenceNumber == 1);
    assert(ack.payloadSize == 0);

    closesocket(client);

    server.join();

    closesocket(listener);

    printf("Test 9 - TCP network transfer: PASSED\n");
}

int main()
{
    assert(InitializeSockets());

    TestHeaderSize();
    TestMessageTypes();
    TestValidation();
    TestSerialization();
    TestDeserialization();
    TestInvalidPacket();
    TestMaxPayload();
    TestQueueName();
    TestNetworkTransfer();

    CleanupSockets();

    printf("\nALL PROTOCOL TESTS PASSED!\n");

    return 0;
}