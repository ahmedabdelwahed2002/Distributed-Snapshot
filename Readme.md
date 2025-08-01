# Distributed System Overview

```text
+-------------------------------------------------------+
|                    DISTRIBUTED SYSTEM                 |
|                                                       |
|  +---------+       +---------+       +---------+      |
|  | Node A  | <-->  | Node B  | <-->  | Node C  |      |
|  +---------+       +---------+       +---------+      |
|      |                 |                 |            |
|   Tokens &          Tokens &          Tokens &        |
|   Messages          Messages          Messages        |
|      |                 |                 |            |
+-------------------------------------------------------+
|                                                       |
|    +--------------------------------------------+     |
|    |               SIMULATOR                    |     |
|    |  - Reads Topology                          |     |
|    |  - Loads Events                            |     |
|    |  - Advances Time (Tick)                    |     |
|    |  - Processes Sending/Receiving             |     |
|    |  - Starts Snapshots                        |     |
|    |  - Collects and Verifies Snapshots         |     |
|    +--------------------------------------------+     |
|                                                       |
|    +---------------------------------------------+    |
|    |                   LOGGER                    |    |
|    |  - Logs Every Event (Message Sent/Received) |    |
|    |  - Logs Snapshot Start/End                  |    |
|    +---------------------------------------------+    |
|                                                       |
+-------------------------------------------------------+


+------------------------------------------------------------+
|                          Node A                            |
|                                                            |
|   Tokens: 5                                                |
|   Inbound Links: From Node B                               |
|   Outbound Links: To Node B                                |
|                                                            |
|   Functions:                                               |
|   - SendTokens(dest, numTokens)                            |
|   - Receive Message: Token / Marker                        |
|   - StartSnapshot                                          |
+------------------------------------------------------------+
