#include "ClientServer.h"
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
        printf("QueueManager initialization failed.\n");

        CleanupSockets();
        return 1;
    }

    SOCKET listenSocket =
        CreateListeningSocket();

    if (listenSocket == INVALID_SOCKET)
    {
        printf("Server initialization failed.\n");

        ClearQueueManager(&manager);
        CleanupSockets();

        return 1;
    }

    RunClientServer(
        listenSocket,
        &manager
    );

    closesocket(listenSocket);

    // Privremeno: potpuno uredno gasenje
    // i cekanje svih niti dodajemo u Danu 6.
    // Manager se ne smije osloboditi
    // dok ga klijentske niti koriste.

    return 0;
}