
#include "../MQClient/MQClient.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <chrono>
#ifdef _DEBUG
#include <crtdbg.h>
#endif

constexpr uint32_t MAX_PAYLOAD = 100 * 1024;

static unsigned char buffer[MAX_PAYLOAD];
static unsigned char expected[MAX_PAYLOAD];

// Generise deterministicki sadrzaj poruke.
void GenerateMessage(
    unsigned char* data,
    uint32_t size,
    uint32_t sequence)
{
    for (uint32_t i = 0; i < size; i++)
    {
        data[i] = (unsigned char)((sequence + i) % 256);
    }

    memcpy(data, &sequence, sizeof(sequence));
}

// Ispisuje rezultate mjerenja performansi.
void PrintResults(
    uint32_t count,
    uint32_t size,
    double seconds)
{
    double totalMB =
        (double)count * size / (1024.0 * 1024.0);

    printf("\n========== RESULTS ==========\n");
    printf("Messages: %u\n", count);
    printf("Message size: %u B\n", size);
    printf("Total data: %.3f MiB\n", totalMB);
    printf("Time: %.3f seconds\n", seconds);

    if (seconds > 0)
    {
        printf("Messages/sec: %.2f\n",
            count / seconds);

        printf("MiB/sec: %.3f\n",
            totalMB / seconds);
    }

    printf("=============================\n");
}

// Salje zadati broj poruka.
bool RunSender(uint32_t count, uint32_t size)
{
    auto start = std::chrono::steady_clock::now();

    uint32_t sent = 0;

    for (uint32_t i = 1; i <= count; i++)
    {
        GenerateMessage(buffer, size, i);

        if (!SendMessage(buffer, size))
        {
            printf("Send failed at message %u\n", i);
            break;
        }

        sent++;

        if (sent % 1000 == 0 || sent == count)
        {
            printf("Sent: %u/%u\n", sent, count);
        }
    }

    auto end = std::chrono::steady_clock::now();

    double seconds =
        std::chrono::duration<double>(end - start).count();

    PrintResults(sent, size, seconds);

    if (sent != count)
    {
        printf("SENDER TEST FAILED\n");
        return false;
    }

    printf("SENDER TEST PASSED\n");
    return true;
}

// Prima, provjerava i potvrdjuje poruke.
bool RunReceiver(uint32_t count, uint32_t size)
{
    auto start = std::chrono::steady_clock::now();
    auto lastReceived = start;

    uint32_t received = 0;

    while (received < count)
    {
        uint32_t actualSize = 0;

        if (!ReceiveMessage(
            buffer,
            MAX_PAYLOAD,
            &actualSize))
        {
            auto now =
                std::chrono::steady_clock::now();

            double waiting =
                std::chrono::duration<double>(
                    now - lastReceived).count();

            if (waiting > 60.0)
            {
                printf("Receive timeout.\n");
                break;
            }

            Sleep(1);
            continue;
        }

        uint32_t expectedSequence = received + 1;

        // Provjera velicine poruke.
        if (actualSize != size)
        {
            printf("Invalid message size at %u\n",
                expectedSequence);

            break;
        }

        GenerateMessage(
            expected,
            size,
            expectedSequence
        );

        // Provjera sadrzaja i FIFO redoslijeda.
        if (memcmp(buffer, expected, size) != 0)
        {
            uint32_t actualSequence = 0;

            memcpy(
                &actualSequence,
                buffer,
                sizeof(actualSequence)
            );

            printf("Invalid message content or order.\n");
            printf("Expected sequence: %u\n",
                expectedSequence);

            printf("Actual sequence: %u\n",
                actualSequence);

            break;
        }

        // ACK se salje tek nakon uspjesne provjere.
        if (!AcknowledgeMessage())
        {
            printf(
                "Acknowledgment failed at message %u\n",
                expectedSequence
            );

            break;
        }

        received++;

        lastReceived =
            std::chrono::steady_clock::now();

        if (received % 1000 == 0 ||
            received == count)
        {
            printf("Received: %u/%u\n",
                received, count);
        }
    }

    auto end = std::chrono::steady_clock::now();

    double seconds =
        std::chrono::duration<double>(end - start).count();

    PrintResults(received, size, seconds);

    if (received != count)
    {
        printf("RECEIVER TEST FAILED\n");
        return false;
    }

    uint32_t extraSize = 0;

    // Provjera da nema dodatnih ili dupliranih poruka.
    for (int i = 0; i < 100; i++)
    {
        if (ReceiveMessage(
            buffer,
            MAX_PAYLOAD,
            &extraSize))
        {
            printf("Unexpected extra message.\n");
            printf("RECEIVER TEST FAILED\n");
            return false;
        }

        Sleep(10);
    }

    printf("All expected messages received in order.\n");
    printf("Message content verified.\n");
    printf("All expected messages acknowledged.\n");
    printf("No extra messages detected.\n");
    printf("RECEIVER TEST PASSED\n");

    return true;
}

int main()
{
#ifdef _DEBUG
    _CrtSetDbgFlag(_CRTDBG_ALLOC_MEM_DF |
        _CRTDBG_LEAK_CHECK_DF);

    _CrtSetReportMode(_CRT_WARN, _CRTDBG_MODE_FILE);
    _CrtSetReportFile(_CRT_WARN, _CRTDBG_FILE_STDERR);
#endif
    char queueName[32] = {};
    int mode = 0;
    int test = 0;

    uint32_t count = 0;
    uint32_t size = 0;

    printf("========== STRESS CLIENT ==========\n");

    printf("Queue name: ");

    if (scanf_s(
        "%31s",
        queueName,
        (unsigned int)sizeof(queueName)) != 1)
    {
        return 1;
    }

    printf("\n1 - Sender\n");
    printf("2 - Receiver\n");
    printf("Choose mode: ");

    if (scanf_s("%d", &mode) != 1 ||
        (mode != 1 && mode != 2))
    {
        return 1;
    }

    printf("\n1 - 10000 messages x 100 B\n");
    printf("2 - 1000 messages x 100 KB\n");
    printf("3 - Custom test\n");
    printf("Choose test: ");

    if (scanf_s("%d", &test) != 1)
        return 1;

    switch (test)
    {
    case 1:
        count = 10000;
        size = 100;
        break;

    case 2:
        count = 1000;
        size = 100 * 1024;
        break;

    case 3:
        printf("Number of messages: ");

        if (scanf_s("%u", &count) != 1)
            return 1;

        printf("Message size in bytes: ");

        if (scanf_s("%u", &size) != 1)
            return 1;

        break;

    default:
        return 1;
    }

    if (count == 0 ||
        count > 1000000 ||
        size < sizeof(uint32_t) ||
        size > MAX_PAYLOAD)
    {
        printf("Invalid test configuration.\n");
        return 1;
    }

    if (!Connect(queueName))
    {
        printf("Connection failed.\n");
        return 1;
    }

    printf("Connected to queue: %s\n", queueName);

    bool success = false;

    if (mode == 1)
        success = RunSender(count, size);
    else
        success = RunReceiver(count, size);

    Disconnect();

    return success ? 0 : 1;
}
