#pragma once

#include "../Common/QueueHashMap.h"

// Moguci rezultati povezivanja procesa na red.
enum AttachResult
{
    ATTACH_SUCCESS,
    ATTACH_INVALID_NAME,
    ATTACH_ALREADY_ATTACHED,
    ATTACH_CREATION_FAILED
};

// Sinhronizovano upravljanje svim redovima servisa.
struct QueueManager
{
    QueueHashMap map;
    CRITICAL_SECTION lock;
    size_t memoryLimit;
    HANDLE sendEvent;
};

// Inicijalizuje upravljac redovima.
// memoryLimit je memorijsko ogranicenje po redu.
bool InitQueueManager(
    QueueManager* manager,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

// Pronalazi ili kreira red sa zadatim nazivom.
MessageQueue* GetOrCreateQueue(
    QueueManager* manager,
    const char* queueName
);

// Povezuje najvise jedan proces na red.
// attachedQueue je izlazni pokazivac na red.
// Vraca rezultat povezivanja.
AttachResult AttachProcess(
    QueueManager* manager,
    const char* queueName,
    MessageQueue** attachedQueue
);

// Odjavljuje proces bez brisanja poruka.
void DetachProcess(MessageQueue* queue);

// Oslobadja redove i kriticnu sekciju upravljaca.
void ClearQueueManager(QueueManager* manager);

// Moguci rezultati dodavanja odlazne poruke.
enum QueueSendResult
{
    QUEUE_SEND_SUCCESS,
    QUEUE_SEND_INVALID_MESSAGE,
    QUEUE_SEND_NOT_ATTACHED,
    QUEUE_SEND_FULL,
    QUEUE_SEND_FAILED
};

// Dodaje kopiju odlazne poruke u red.
// sequenceNumber je dodijeljeni redni broj.
QueueSendResult EnqueueOutgoingMessage(
    MessageQueue* queue,
    const void* data,
    uint32_t size,
    uint32_t* sequenceNumber
);

// Moguci rezultati prijema poruke.
enum QueueReceiveResult
{
    QUEUE_RECEIVE_SUCCESS,
    QUEUE_RECEIVE_DUPLICATE,
    QUEUE_RECEIVE_OUT_OF_ORDER,
    QUEUE_RECEIVE_INVALID,
    QUEUE_RECEIVE_FAILED
};

// Cuva dolaznu poruku uz provjeru rednog broja.
// Prepoznaje duplikate i neispravan redoslijed.
QueueReceiveResult StoreIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size
);

// Kopira sljedecu odlaznu poruku u bafer.
// sequenceNumber i messageSize su izlazni parametri.
// Postuje ogranicenje prozora nepotvrdjenih poruka.
bool CopyOutgoingMessage(
    MessageQueue* queue,
    uint32_t* sequenceNumber,
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize
);

// Pomjera pokazivac na sljedecu odlaznu poruku.
// Ne uklanja nepotvrdjenu poruku iz reda.
bool AdvanceOutgoingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber
);

// Prikuplja pokazivace na redove do kapaciteta.
// Vraca ukupan broj redova u upravljacu.
size_t CollectQueues(
    QueueManager* manager,
    MessageQueue** queues,
    size_t capacity
);

// Kopira prvu dolaznu poruku u odredisni bafer.
// Ne uklanja poruku prije potvrde procesa.
bool CopyIncomingMessage(
    MessageQueue* queue,
    uint32_t* sequenceNumber,
    void* buffer,
    uint32_t bufferCapacity,
    uint32_t* messageSize
);

// Potvrdjuje obradu prve dolazne poruke.
// Uklanja poruku ako je redni broj ispravan.
bool AcknowledgeIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber
);

// Obradjuje kumulativni ACK udaljenog servisa.
// Uklanja potvrdjene odlazne poruke.
bool AcknowledgeOutgoingMessages(
    MessageQueue* queue,
    uint32_t sequenceNumber
);

// Vraca posljednji redni broj primljene poruke.
uint32_t GetLastReceivedSequence(
    MessageQueue* queue
);

// Pronalazi postojeci red bez kreiranja novog.
// Vraca nullptr ako red ne postoji.
MessageQueue* GetExistingQueue(
    QueueManager* manager,
    const char* queueName
);

// Priprema nepotvrdjene poruke za ponovno slanje
// nakon obnavljanja peer konekcije.
void ResetOutgoingMessages(
    QueueManager* manager
);

// Vraca redni broj ACK potvrde koju treba poslati.
// Vraca nulu ako nema potvrde na cekanju.
uint32_t GetPendingPeerAck(
    MessageQueue* queue
);

// Evidentira posljednju poslatu ACK potvrdu.
void MarkPeerAckSent(
    MessageQueue* queue,
    uint32_t sequence
);