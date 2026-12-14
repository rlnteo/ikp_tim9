
#include "ClientServer.h"
#include "../Common/ProtocolIO.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

struct ClientContext
{
    SOCKET socket;
    QueueManager* manager;
    HANDLE thread;
    HANDLE stopEvent;
    ClientContext* next;
};

static bool IsStopping(ClientContext* context)
{
    return WaitForSingleObject(
        context->stopEvent, 0) != WAIT_TIMEOUT;
}

// Cekanje spremnosti soketa.
// 1 - spreman, 0 - timeout, -1 - greska ili gasenje.

static int WaitForSocket(
    ClientContext* context,
    bool writing,
    long timeoutMs)
{
    if (IsStopping(context))
        return -1;

    fd_set sockets;

    FD_ZERO(&sockets);
    FD_SET(context->socket, &sockets);

    timeval timeout = {};

    timeout.tv_sec = timeoutMs / 1000;
    timeout.tv_usec = (timeoutMs % 1000) * 1000;

    int result = select(
        0,
        writing ? nullptr : &sockets,
        writing ? &sockets : nullptr,
        nullptr,
        &timeout
    );

    if (result == SOCKET_ERROR ||
        IsStopping(context))
    {
        return -1;
    }

    return result > 0 ? 1 : 0;
}

// Prijem svih bajtova uz provjeru gasenja.

static bool ReceiveClientBytes(
    ClientContext* context,
    void* buffer,
    int length)
{
    char* data = (char*)buffer;

    int totalReceived = 0;

    while (totalReceived < length)
    {
        int ready = WaitForSocket(
            context, false, 100);

        if (ready < 0)
            return false;

        if (ready == 0)
            continue;

        int received = recv(
            context->socket,
            data + totalReceived,
            length - totalReceived,
            0
        );

        if (received == 0)
            return false;

        if (received == SOCKET_ERROR)
        {
            if (WSAGetLastError() == WSAEWOULDBLOCK)
                continue;

            return false;
        }

        totalReceived += received;
    }

    return true;
}

// Slanje svih bajtova uz provjeru gasenja.

static bool SendClientBytes(
    ClientContext* context,
    const void* buffer,
    int length)
{
    const char* data = (const char*)buffer;

    int totalSent = 0;

    while (totalSent < length)
    {
        int ready = WaitForSocket(
            context, true, 100);

        if (ready < 0)
            return false;

        if (ready == 0)
            continue;

        int sent = send(
            context->socket,
            data + totalSent,
            length - totalSent,
            0
        );

        if (sent == 0)
            return false;

        if (sent == SOCKET_ERROR)
        {
            if (WSAGetLastError() == WSAEWOULDBLOCK)
                continue;

            return false;
        }

        totalSent += sent;
    }

    return true;
}

static bool ReceiveClientHeader(
    ClientContext* context,
    ProtocolHeader* header)
{
    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    if (!ReceiveClientBytes(
        context,
        buffer,
        (int)PROTOCOL_HEADER_SIZE))
    {
        return false;
    }

    return DeserializeHeader(buffer, header);
}

static bool ReceiveClientPayload(
    ClientContext* context,
    const ProtocolHeader* header,
    void* buffer,
    size_t capacity)
{
    if (!ValidateHeader(header))
        return false;

    if (header->payloadSize == 0)
        return true;

    if (buffer == nullptr ||
        capacity < header->payloadSize)
    {
        return false;
    }

    return ReceiveClientBytes(
        context,
        buffer,
        (int)header->payloadSize
    );
}

static bool SendClientPacket(
    ClientContext* context,
    const ProtocolHeader* header,
    const void* payload)
{
    if (!ValidateHeader(header))
        return false;

    if (header->payloadSize > 0 &&
        payload == nullptr)
    {
        return false;
    }

    unsigned char buffer[PROTOCOL_HEADER_SIZE];

    if (!SerializeHeader(header, buffer))
        return false;

    if (!SendClientBytes(
        context,
        buffer,
        (int)PROTOCOL_HEADER_SIZE))
    {
        return false;
    }

    if (header->payloadSize == 0)
        return true;

    return SendClientBytes(
        context,
        payload,
        (int)header->payloadSize
    );
}

// Automatska isporuka prve dostupne poruke.

static bool DeliverPendingMessage(
    ClientContext* context,
    MessageQueue* queue,
    char* buffer,
    uint32_t* pendingSequence)
{
    // Prethodna poruka jos nije potvrdjena.

    if (*pendingSequence != 0)
        return true;

    uint32_t sequence = 0;
    uint32_t size = 0;

    bool found = CopyIncomingMessage(
        queue,
        &sequence,
        buffer,
        PROTOCOL_MAX_PAYLOAD,
        &size
    );

    if (!found)
        return true;

    ProtocolHeader header = {};

    header.type = MSG_DELIVER;
    header.sequenceNumber = sequence;
    header.payloadSize = size;

    strcpy_s(header.queueName, queue->name);

    if (!SendClientPacket(
        context,
        &header,
        buffer))
    {
        return false;
    }

    *pendingSequence = sequence;

    printf(
        "Automatic delivery: queue=%s, seq=%u, size=%u\n",
        queue->name,
        sequence,
        size
    );

    return true;
}

// Obrada lokalnog klijenta.

static DWORD WINAPI ClientThread(LPVOID parameter)
{
    ClientContext* context =
        (ClientContext*)parameter;

    QueueManager* manager = context->manager;

    MessageQueue* attachedQueue = nullptr;

    char* buffer = (char*)malloc(
        PROTOCOL_MAX_PAYLOAD
    );

    if (buffer == nullptr)
    {
        shutdown(context->socket, SD_BOTH);
        return 1;
    }

    uint32_t pendingSequence = 0;

    ProtocolHeader request = {};

    if (ReceiveClientHeader(context, &request) &&
        request.type == MSG_ATTACH &&
        request.payloadSize == 0 &&
        request.sequenceNumber == 0)
    {
        AttachResult result = AttachProcess(
            manager,
            request.queueName,
            &attachedQueue
        );

        ProtocolHeader response = {};

        response.type =
            result == ATTACH_SUCCESS
            ? MSG_ATTACH_OK
            : MSG_ATTACH_ERROR;

        strcpy_s(
            response.queueName,
            request.queueName
        );

        bool sent = SendClientPacket(
            context,
            &response,
            nullptr
        );

        if (sent && result == ATTACH_SUCCESS)
        {
            printf(
                "Process attached to queue: %s\n",
                attachedQueue->name
            );

            while (!IsStopping(context))
            {
                // Pokusaj automatske isporuke.

                if (!DeliverPendingMessage(
                    context,
                    attachedQueue,
                    buffer,
                    &pendingSequence))
                {
                    break;
                }

                // Cekanje zahtjeva klijenta.
                // Periodicno provjeravamo nove poruke.

                int ready = WaitForSocket(
                    context,
                    false,
                    pendingSequence == 0 ? 10 : 100
                );

                if (ready < 0)
                    break;

                if (ready == 0)
                    continue;

                ProtocolHeader nextRequest = {};

                if (!ReceiveClientHeader(
                    context,
                    &nextRequest))
                {
                    break;
                }

                if (strcmp(
                    nextRequest.queueName,
                    attachedQueue->name) != 0)
                {
                    break;
                }

                // Odvajanje procesa.

                if (nextRequest.type == MSG_DETACH)
                    break;

                // Potvrda automatski isporucene poruke.

                if (nextRequest.type == MSG_PROCESS_ACK)
                {
                    if (nextRequest.payloadSize != 0 ||
                        nextRequest.sequenceNumber == 0)
                    {
                        break;
                    }

                    bool acknowledged = false;

                    if (pendingSequence != 0 &&
                        nextRequest.sequenceNumber ==
                        pendingSequence)
                    {
                        acknowledged =
                            AcknowledgeIncomingMessage(
                                attachedQueue,
                                pendingSequence
                            );
                    }

                    ProtocolHeader ackResponse = {};

                    ackResponse.type =
                        acknowledged
                        ? MSG_PROCESS_ACK_OK
                        : MSG_PROCESS_ACK_ERROR;

                    ackResponse.sequenceNumber =
                        nextRequest.sequenceNumber;

                    strcpy_s(
                        ackResponse.queueName,
                        attachedQueue->name
                    );

                    if (acknowledged)
                    {
                        printf(
                            "Process ACK: queue=%s, seq=%u\n",
                            attachedQueue->name,
                            pendingSequence
                        );

                        pendingSequence = 0;

                        if (manager->sendEvent != nullptr)
                        {
                            SetEvent(manager->sendEvent);
                        }
                    }

                    if (!SendClientPacket(
                        context,
                        &ackResponse,
                        nullptr))
                    {
                        break;
                    }

                    // Sljedeca poruka moze biti
                    // isporucena tek nakon ACK-a.

                    if (!acknowledged)
                        break;

                    continue;
                }

                // Zahtjev za slanje nove poruke.

                if (nextRequest.type != MSG_SEND ||
                    nextRequest.sequenceNumber != 0 ||
                    nextRequest.payloadSize == 0 ||
                    nextRequest.payloadSize >
                    PROTOCOL_MAX_PAYLOAD)
                {
                    break;
                }

                if (!ReceiveClientPayload(
                    context,
                    &nextRequest,
                    buffer,
                    PROTOCOL_MAX_PAYLOAD))
                {
                    break;
                }

                uint32_t sequence = 0;

                QueueSendResult sendResult =
                    EnqueueOutgoingMessage(
                        attachedQueue,
                        buffer,
                        nextRequest.payloadSize,
                        &sequence
                    );

                ProtocolHeader sendResponse = {};

                sendResponse.type =
                    sendResult == QUEUE_SEND_SUCCESS
                    ? MSG_SEND_OK
                    : MSG_SEND_ERROR;

                sendResponse.sequenceNumber = sequence;

                strcpy_s(
                    sendResponse.queueName,
                    attachedQueue->name
                );

                if (sendResult == QUEUE_SEND_SUCCESS)
                {
                    if (manager->sendEvent != nullptr)
                    {
                        SetEvent(manager->sendEvent);
                    }

                    printf(
                        "Message stored: queue=%s, seq=%u, size=%u\n",
                        attachedQueue->name,
                        sequence,
                        nextRequest.payloadSize
                    );
                }
                else
                {
                    printf(
                        "Message rejected: queue=%s, error=%d\n",
                        attachedQueue->name,
                        (int)sendResult
                    );
                }

                if (!SendClientPacket(
                    context,
                    &sendResponse,
                    nullptr))
                {
                    break;
                }
            }
        }
    }

    if (attachedQueue != nullptr)
    {
        printf(
            "Process detached from queue: %s\n",
            attachedQueue->name
        );

        DetachProcess(attachedQueue);
    }

    shutdown(context->socket, SD_BOTH);

    free(buffer);

    return 0;
}

// Oslobadjanje zavrsenih klijentskih niti.

static void CleanupFinishedClients(
    ClientContext** head)
{
    ClientContext** current = head;

    while (*current != nullptr)
    {
        ClientContext* context = *current;

        if (WaitForSingleObject(
            context->thread,
            0) == WAIT_OBJECT_0)
        {
            *current = context->next;

            closesocket(context->socket);

            CloseHandle(context->thread);

            free(context);
        }
        else
        {
            current = &context->next;
        }
    }
}

// Zaustavljanje svih aktivnih klijenata.

static void StopAllClients(
    ClientContext** head)
{
    printf("Stopping local clients...\n");

    while (*head != nullptr)
    {
        ClientContext* context = *head;

        WaitForSingleObject(
            context->thread,
            INFINITE
        );

        closesocket(context->socket);

        CloseHandle(context->thread);

        *head = context->next;

        free(context);
    }

    printf("All local client threads stopped.\n");
}

// Kreiranje lokalnog TCP servera.

SOCKET CreateListeningSocket()
{
    SOCKET listenSocket = socket(
        AF_INET,
        SOCK_STREAM,
        IPPROTO_TCP
    );

    if (listenSocket == INVALID_SOCKET)
        return INVALID_SOCKET;

    sockaddr_in address = {};

    address.sin_family = AF_INET;
    address.sin_port = htons(SERVER_PORT);
    address.sin_addr.s_addr =
        htonl(INADDR_LOOPBACK);

    if (bind(
        listenSocket,
        (sockaddr*)&address,
        sizeof(address)) == SOCKET_ERROR)
    {
        closesocket(listenSocket);
        return INVALID_SOCKET;
    }

    if (listen(
        listenSocket,
        SOMAXCONN) == SOCKET_ERROR)
    {
        closesocket(listenSocket);
        return INVALID_SOCKET;
    }

    u_long nonBlocking = 1;

    if (ioctlsocket(
        listenSocket,
        FIONBIO,
        &nonBlocking) == SOCKET_ERROR)
    {
        closesocket(listenSocket);
        return INVALID_SOCKET;
    }

    return listenSocket;
}

// Prihvatanje novih lokalnih klijenata.

void RunClientServer(
    SOCKET listenSocket,
    QueueManager* manager,
    HANDLE stopEvent)
{
    if (listenSocket == INVALID_SOCKET ||
        manager == nullptr ||
        stopEvent == nullptr)
    {
        return;
    }

    ClientContext* clients = nullptr;

    printf(
        "MQService listening on port %hu\n",
        SERVER_PORT
    );

    while (WaitForSingleObject(
        stopEvent, 0) == WAIT_TIMEOUT)
    {
        CleanupFinishedClients(&clients);

        fd_set readSockets;

        FD_ZERO(&readSockets);
        FD_SET(listenSocket, &readSockets);

        timeval timeout = {};

        timeout.tv_sec = 0;
        timeout.tv_usec = 200000;

        int result = select(
            0,
            &readSockets,
            nullptr,
            nullptr,
            &timeout
        );

        if (result == SOCKET_ERROR)
            break;

        if (result == 0)
            continue;

        if (WaitForSingleObject(
            stopEvent, 0) != WAIT_TIMEOUT)
        {
            break;
        }

        SOCKET client = accept(
            listenSocket,
            nullptr,
            nullptr
        );

        if (client == INVALID_SOCKET)
        {
            if (WSAGetLastError() == WSAEWOULDBLOCK)
                continue;

            break;
        }

        u_long nonBlocking = 1;

        if (ioctlsocket(
            client,
            FIONBIO,
            &nonBlocking) == SOCKET_ERROR)
        {
            closesocket(client);
            continue;
        }

        ClientContext* context =
            (ClientContext*)calloc(
                1,
                sizeof(ClientContext)
            );

        if (context == nullptr)
        {
            closesocket(client);
            continue;
        }

        context->socket = client;
        context->manager = manager;
        context->stopEvent = stopEvent;

        context->thread = CreateThread(
            nullptr,
            0,
            ClientThread,
            context,
            0,
            nullptr
        );

        if (context->thread == nullptr)
        {
            closesocket(client);
            free(context);
            continue;
        }

        context->next = clients;

        clients = context;
    }

    SetEvent(stopEvent);

    printf("Local server stopping...\n");

    StopAllClients(&clients);

    printf("Local server stopped.\n");
}