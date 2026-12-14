
#include "ClientServer.h"
#include "PeerConnection.h"
#include <stdio.h>

int main()
{
    printf("Starting MQService...\n");

    unsigned int memoryMB = 0;
    unsigned int queueCount = 0;

    printf("Memory limit per queue (MB): ");

    if (scanf_s("%u", &memoryMB) != 1 ||
        memoryMB == 0 ||
        memoryMB > 4096)
    {
        printf("Invalid memory limit.\n");
        return 1;
    }

    size_t memoryLimit =
        (size_t)memoryMB * 1024 * 1024;

    if (!InitializeSockets())
    {
        printf("WinSock initialization failed.\n");
        return 1;
    }

    QueueManager manager;

    if (!InitQueueManager(&manager, memoryLimit))
    {
        CleanupSockets();
        return 1;
    }

    printf("Number of initial queues: ");

    if (scanf_s("%u", &queueCount) != 1 ||
        queueCount > 10000)
    {
        printf("Invalid queue count.\n");

        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    for (unsigned int i = 0; i < queueCount; i++)
    {
        char queueName[QUEUE_NAME_SIZE] = {};

        printf("Queue %u name: ", i + 1);

        if (scanf_s(
            "%31s",
            queueName,
            (unsigned int)sizeof(queueName)) != 1)
        {
            ClearQueueManager(&manager);
            CleanupSockets();

            return 1;
        }

        if (GetExistingQueue(
            &manager, queueName) != nullptr)
        {
            printf("Queue already exists.\n");

            ClearQueueManager(&manager);
            CleanupSockets();

            return 1;
        }

        MessageQueue* queue =
            GetOrCreateQueue(&manager, queueName);

        if (queue == nullptr)
        {
            printf("Queue creation failed.\n");

            ClearQueueManager(&manager);
            CleanupSockets();

            return 1;
        }

        printf("Queue created: %s\n", queueName);
    }

    printf(
        "Memory limit per queue: %u MB\n",
        memoryMB
    );

    printf(
        "Initial queues created: %u\n",
        queueCount
    );

    SOCKET listenSocket =
        CreateListeningSocket();

    if (listenSocket == INVALID_SOCKET)
    {
        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    manager.sendEvent = CreateEvent(
        nullptr,
        FALSE,
        TRUE,
        nullptr
    );

    if (manager.sendEvent == nullptr)
    {
        closesocket(listenSocket);
        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    PeerReconnectContext reconnect = {};

    reconnect.manager = &manager;
    reconnect.running = 1;

    printf("\n1 - Wait for peer service\n");
    printf("2 - Connect to peer service\n");
    printf("Choose mode: ");

    bool validMode = false;

    if (scanf_s("%d", &reconnect.mode) == 1)
    {
        if (reconnect.mode == 1)
        {
            validMode = true;
        }
        else if (reconnect.mode == 2)
        {
            printf("Enter peer IP address: ");

            if (scanf_s(
                "%63s",
                reconnect.ipAddress,
                (unsigned int)
                sizeof(reconnect.ipAddress)) == 1)
            {
                in_addr address = {};

                validMode = inet_pton(
                    AF_INET,
                    reconnect.ipAddress,
                    &address
                ) == 1;
            }
        }
    }

    if (!validMode)
    {
        printf("Invalid peer configuration.\n");

        CloseHandle(manager.sendEvent);
        closesocket(listenSocket);
        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    HANDLE reconnectThread = CreateThread(
        nullptr,
        0,
        PeerReconnectThread,
        &reconnect,
        0,
        nullptr
    );

    if (reconnectThread == nullptr)
    {
        CloseHandle(manager.sendEvent);
        closesocket(listenSocket);
        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    printf("Peer reconnection thread started.\n");
    printf("Local client server is ready.\n");

    RunClientServer(
        listenSocket,
        &manager
    );

    InterlockedExchange(
        &reconnect.running, 0
    );

    SetEvent(manager.sendEvent);

    closesocket(listenSocket);

    // Graceful shutdown - naredni korak.

    ExitProcess(0);
}
