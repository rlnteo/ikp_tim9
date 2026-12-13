#include "ClientServer.h"
#include "PeerConnection.h"
#include <stdio.h>

int main()
{
    printf("Starting MQService...\n");

    if (!InitializeSockets())
    {
        printf("WinSock initialization failed.\n");
        return 1;
    }

    QueueManager manager;

    if (!InitQueueManager(&manager))
    {
        CleanupSockets();
        return 1;
    }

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

    int mode = 0;

    printf("\n1 - Wait for peer service\n");
    printf("2 - Connect to peer service\n");
    printf("Choose mode: ");

    SOCKET peerSocket = INVALID_SOCKET;

    if (scanf_s("%d", &mode) == 1)
    {
        if (mode == 1)
        {
            SOCKET peerListener =
                CreatePeerListener(PEER_PORT);

            if (peerListener != INVALID_SOCKET)
            {
                peerSocket =
                    AcceptPeerConnection(peerListener);

                closesocket(peerListener);
            }
        }
        else if (mode == 2)
        {
            char ipAddress[64] = {};

            printf("Enter peer IP address: ");

            if (scanf_s(
                "%63s",
                ipAddress,
                (unsigned int)sizeof(ipAddress)) == 1)
            {
                peerSocket = ConnectToPeer(
                    ipAddress,
                    PEER_PORT
                );
            }
        }
    }

    if (peerSocket == INVALID_SOCKET)
    {
        printf("Peer connection failed.\n");

        CloseHandle(manager.sendEvent);
        closesocket(listenSocket);
        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    PeerContext context = {};

    context.socket = peerSocket;
    context.manager = &manager;
    context.running = 1;
    context.sendEvent = manager.sendEvent;

    InitializeCriticalSection(
        &context.socketSendLock
    );

    HANDLE peerThread = CreateThread(
        nullptr,
        0,
        PeerCommunicationThread,
        &context,
        0,
        nullptr
    );

    if (peerThread == nullptr)
    {
        closesocket(peerSocket);
        CloseHandle(manager.sendEvent);
        closesocket(listenSocket);
        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    printf("Peer communication started.\n");

    RunClientServer(
        listenSocket,
        &manager
    );

    InterlockedExchange(&context.running, 0);
    SetEvent(manager.sendEvent);

    // PeerCommunicationThread zatvara peer socket.
    // Uredno gasenje svih niti dodajemo kasnije.

    closesocket(listenSocket);

    ExitProcess(0);
}