
#pragma once

#include <stdint.h>
#include "../Common/SocketUtils.h"

// Port lokalnog MQService servisa.
constexpr unsigned short LOCAL_SERVICE_PORT = 5600;

// Povezuje proces na imenovani red.
// Vraca true ako je povezivanje uspjesno.
bool Connect(char* queueName);

// Prekida konekciju i oslobadja resurse.
// Nepotvrdjene poruke ostaju u redu.
void Disconnect();

// Salje poruku lokalnom MQService servisu.
// data - adresa sadrzaja poruke.
// size - velicina poruke u bajtovima.
// Vraca true ako je servis prihvatio poruku.
bool SendMessage(
    const void* data,
    uint32_t size
);

// Preuzima automatski primljenu poruku.
// buffer - odredisni bafer.
// bufferCapacity - kapacitet bafera.
// messageSize - stvarna velicina poruke.
// Ne uklanja poruku iz reda.
bool ReceiveMessage(
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize
);

// Potvrdjuje da je aplikacija obradila poruku.
// Nakon potvrde servis moze isporuciti
// sljedecu poruku iz reda.
bool AcknowledgeMessage();
