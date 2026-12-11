#pragma once

#include "../Common/SocketUtils.h"

constexpr unsigned short LOCAL_SERVICE_PORT = 5600;

bool Connect(char* queueName);

void Disconnect();