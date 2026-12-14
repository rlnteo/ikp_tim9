#pragma once

#include "PeerConnection.h"

// Nit za prijem poruka, ACK potvrda i naziva redova.
// parameter pokazuje na PeerContext.
// Vraca izlazni kod niti.
DWORD WINAPI PeerReceiverThread(
    LPVOID parameter
);