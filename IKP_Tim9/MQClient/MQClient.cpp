
#include "MQClient.h"
#include "../Common/ProtocolIO.h"
#include <string.h>

static SOCKET clientSocket = INVALID_SOCKET;
static bool socketsInitialized = false;

static char connectedQueue[PROTOCOL_QUEUE_NAME_SIZE] = {};

static volatile LONG running = 0;

static HANDLE receiverThread = nullptr;
static HANDLE responseEvent = nullptr;
static HANDLE stopEvent = nullptr;

static SRWLOCK stateLock = SRWLOCK_INIT;
static SRWLOCK apiLock = SRWLOCK_INIT;

static ProtocolHeader lastResponse = {};

static unsigned char incomingBuffer[PROTOCOL_MAX_PAYLOAD];

static uint32_t incomingSize = 0;
static uint32_t incomingSequence = 0;
static bool messageReady = false;
static bool messageTaken = false;

static void StopConnection()
{
    InterlockedExchange(&running, 0);

    if (stopEvent != nullptr)
        SetEvent(stopEvent);

    if (responseEvent != nullptr)
        SetEvent(responseEvent);
}

static DWORD WINAPI ReceiverThread(LPVOID)
{
    while (InterlockedCompareExchange(
        &running, 0, 0) != 0)
    {
        ProtocolHeader header = {};

        if (!ReceiveHeader(clientSocket, &header))
            break;

        if (strcmp(
            header.queueName,
            connectedQueue) != 0)
        {
            break;
        }

        if (header.type == MSG_DELIVER)
        {
            if (header.sequenceNumber == 0 ||
                header.payloadSize == 0 ||
                header.payloadSize > PROTOCOL_MAX_PAYLOAD)
            {
                break;
            }

            AcquireSRWLockExclusive(&stateLock);

            if (messageReady)
            {
                ReleaseSRWLockExclusive(&stateLock);
                break;
            }

            bool received = ReceivePayload(
                clientSocket,
                &header,
                incomingBuffer,
                sizeof(incomingBuffer)
            );

            if (received)
            {
                incomingSize = header.payloadSize;
                incomingSequence = header.sequenceNumber;
                messageReady = true;
                messageTaken = false;
            }

            ReleaseSRWLockExclusive(&stateLock);

            if (!received)
                break;
        }
        else if (
            header.type == MSG_SEND_OK ||
            header.type == MSG_SEND_ERROR ||
            header.type == MSG_PROCESS_ACK_OK ||
            header.type == MSG_PROCESS_ACK_ERROR)
        {
            if (header.payloadSize != 0)
                break;

            AcquireSRWLockExclusive(&stateLock);

            lastResponse = header;

            ReleaseSRWLockExclusive(&stateLock);

            SetEvent(responseEvent);
        }
        else
        {
            break;
        }
    }

    StopConnection();

    return 0;
}

static void DisconnectInternal()
{
    // Signalizacija prijemnoj niti da zavrsi rad.
    StopConnection();

    // Prekid komunikacije i blokirajuceg recv poziva.
    if (clientSocket != INVALID_SOCKET)
    {
        shutdown(clientSocket, SD_BOTH);
    }

    // Cekanje zavrsetka prijemne niti.
    if (receiverThread != nullptr)
    {
        WaitForSingleObject(
            receiverThread,
            INFINITE
        );

        CloseHandle(receiverThread);
        receiverThread = nullptr;
    }

    // Zatvaranje soketa nakon zavrsetka niti.
    if (clientSocket != INVALID_SOCKET)
    {
        closesocket(clientSocket);
        clientSocket = INVALID_SOCKET;
    }

    // Oslobadjanje event handle-ova.
    if (responseEvent != nullptr)
    {
        CloseHandle(responseEvent);
        responseEvent = nullptr;
    }

    if (stopEvent != nullptr)
    {
        CloseHandle(stopEvent);
        stopEvent = nullptr;
    }

    // Resetovanje stanja klijenta.
    AcquireSRWLockExclusive(&stateLock);

    incomingSize = 0;
    incomingSequence = 0;
    messageReady = false;
    messageTaken = false;
    lastResponse = {};

    ReleaseSRWLockExclusive(&stateLock);

    memset(
        connectedQueue,
        0,
        sizeof(connectedQueue)
    );

    // Oslobadjanje WinSock resursa.
    if (socketsInitialized)
    {
        CleanupSockets();
        socketsInitialized = false;
    }
}

bool Connect(char* queueName)
{
    AcquireSRWLockExclusive(&apiLock);

    if (clientSocket != INVALID_SOCKET ||
        queueName == nullptr)
    {
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    size_t length = strnlen_s(
        queueName,
        PROTOCOL_QUEUE_NAME_SIZE
    );

    if (length == 0 ||
        length >= PROTOCOL_QUEUE_NAME_SIZE)
    {
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    bool success = false;

    do
    {
        if (!InitializeSockets())
            break;

        socketsInitialized = true;

        clientSocket = socket(
            AF_INET,
            SOCK_STREAM,
            IPPROTO_TCP
        );

        if (clientSocket == INVALID_SOCKET)
            break;

        sockaddr_in address = {};

        address.sin_family = AF_INET;
        address.sin_port = htons(LOCAL_SERVICE_PORT);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

        if (connect(
            clientSocket,
            (sockaddr*)&address,
            sizeof(address)) == SOCKET_ERROR)
        {
            break;
        }

        ProtocolHeader request = {};

        request.type = MSG_ATTACH;

        strcpy_s(request.queueName, queueName);

        if (!SendPacket(
            clientSocket,
            &request,
            nullptr))
        {
            break;
        }

        ProtocolHeader response = {};

        if (!ReceiveHeader(clientSocket, &response))
            break;

        if (response.type != MSG_ATTACH_OK ||
            response.payloadSize != 0 ||
            response.sequenceNumber != 0 ||
            strcmp(response.queueName, queueName) != 0)
        {
            break;
        }

        strcpy_s(connectedQueue, queueName);

        responseEvent = CreateEvent(
            nullptr, FALSE, FALSE, nullptr);

        stopEvent = CreateEvent(
            nullptr, TRUE, FALSE, nullptr);

        if (responseEvent == nullptr ||
            stopEvent == nullptr)
        {
            break;
        }

        InterlockedExchange(&running, 1);

        receiverThread = CreateThread(
            nullptr,
            0,
            ReceiverThread,
            nullptr,
            0,
            nullptr
        );

        if (receiverThread == nullptr)
            break;

        success = true;

    } while (false);

    if (!success)
        DisconnectInternal();

    ReleaseSRWLockExclusive(&apiLock);

    return success;
}

void Disconnect()
{
    AcquireSRWLockExclusive(&apiLock);

    DisconnectInternal();

    ReleaseSRWLockExclusive(&apiLock);
}

static bool WaitForResponse(
    ProtocolHeader* response)
{
    HANDLE events[2] =
    {
        stopEvent,
        responseEvent
    };

    DWORD result = WaitForMultipleObjects(
        2,
        events,
        FALSE,
        30000
    );

    if (result != WAIT_OBJECT_0 + 1)
        return false;

    if (InterlockedCompareExchange(
        &running, 0, 0) == 0)
    {
        return false;
    }

    AcquireSRWLockShared(&stateLock);

    *response = lastResponse;

    ReleaseSRWLockShared(&stateLock);

    return true;
}

bool SendMessage(
    const void* data,
    uint32_t size)
{
    AcquireSRWLockExclusive(&apiLock);

    if (InterlockedCompareExchange(
        &running, 0, 0) == 0 ||
        data == nullptr ||
        size == 0 ||
        size > PROTOCOL_MAX_PAYLOAD)
    {
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    ProtocolHeader request = {};

    request.type = MSG_SEND;
    request.payloadSize = size;

    strcpy_s(request.queueName, connectedQueue);

    ResetEvent(responseEvent);

    ProtocolHeader response = {};

    bool success =
        SendPacket(clientSocket, &request, data) &&
        WaitForResponse(&response);

    if (!success)
    {
        DisconnectInternal();
    }
    else if (response.type == MSG_SEND_ERROR)
    {
        success = false;
    }
    else if (response.type != MSG_SEND_OK ||
        response.sequenceNumber == 0)
    {
        success = false;
        DisconnectInternal();
    }

    ReleaseSRWLockExclusive(&apiLock);

    return success;
}

bool ReceiveMessage(
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize)
{
    if (messageSize != nullptr)
        *messageSize = 0;

    if (buffer == nullptr ||
        bufferCapacity == 0 ||
        messageSize == nullptr)
    {
        return false;
    }

    AcquireSRWLockExclusive(&apiLock);

    if (InterlockedCompareExchange(
        &running, 0, 0) == 0)
    {
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    AcquireSRWLockExclusive(&stateLock);

    if (!messageReady ||
        messageTaken ||
        incomingSize > bufferCapacity)
    {
        ReleaseSRWLockExclusive(&stateLock);
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    memcpy(buffer, incomingBuffer, incomingSize);

    *messageSize = incomingSize;

    messageTaken = true;

    ReleaseSRWLockExclusive(&stateLock);
    ReleaseSRWLockExclusive(&apiLock);

    return true;
}
bool AcknowledgeMessage()
{
    AcquireSRWLockExclusive(&apiLock);

    if (InterlockedCompareExchange(
        &running, 0, 0) == 0)
    {
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    AcquireSRWLockExclusive(&stateLock);

    if (!messageReady || !messageTaken)
    {
        ReleaseSRWLockExclusive(&stateLock);
        ReleaseSRWLockExclusive(&apiLock);
        return false;
    }

    uint32_t sequence = incomingSequence;

    messageReady = false;
    messageTaken = false;
    incomingSize = 0;
    incomingSequence = 0;

    ReleaseSRWLockExclusive(&stateLock);

    ProtocolHeader ack = {};

    ack.type = MSG_PROCESS_ACK;
    ack.sequenceNumber = sequence;

    strcpy_s(ack.queueName, connectedQueue);

    ResetEvent(responseEvent);

    ProtocolHeader response = {};

    bool success =
        SendPacket(clientSocket, &ack, nullptr) &&
        WaitForResponse(&response);

    if (!success ||
        response.type != MSG_PROCESS_ACK_OK ||
        response.sequenceNumber != sequence)
    {
        DisconnectInternal();

        ReleaseSRWLockExclusive(&apiLock);

        return false;
    }

    ReleaseSRWLockExclusive(&apiLock);

    return true;
}
