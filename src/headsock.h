#include <sys/socket.h>
#include <netinet/in.h>
#include <stdio.h>
#include <netdb.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>
#include <math.h>
#include <stdlib.h>
#include <sys/stat.h>
#include <errno.h>
#include <fcntl.h>

// Configuration Parameters
#define DATA_UNIT_SIZE 100 // 100 Bytes
#define IS_VARYING_BATCH_SIZE 1
#define MAX_BATCH_SIZE 3

// Packet Structure
typedef struct {
    uint8_t seq_num;  // 0 to 2
    uint32_t len;
    char data[DATA_UNIT_SIZE];
} data_unit_packet;

typedef struct {
    uint8_t seq_num;  // Set to 1
    uint8_t len_rcvd; // ACKs the number of DUs received 
} ack_packet;
