# Test inventory and execution

The solution had **44 test methods and 46 executable cases** before the migration from xUnit v3. The TUnit suites retain those cases, including all three inputs to the parameterized connection-string test.

| Suite | Test class | Methods | Cases | Coverage |
| --- | --- | ---: | ---: | --- |
| Unit | `PostgreSqlHubLifetimeManagerTests` | 21 | 21 | Construction, connection and group lifecycle, routing, exclusions, and invocation content |
| Unit | `PostgreSqlSignalRBuilderExtensionsTests` | 10 | 12 | Overload validation and dependency injection registration |
| Integration | `PostgreSqlBackplaneIntegrationTests` | 13 | 13 | Local and cross-instance message delivery over PostgreSQL LISTEN/NOTIFY |
| Integration | `PostgreSqlOutboxTransportTests` | 2 | 3 | Serialized byte boundary and exact large-payload delivery to SignalR clients on two instances |
| Integration | `PostgreSqlOutboxLifecycleTests` | 4 | 4 | Unlogged table creation, delayed reads, publisher shutdown, and listener reconnect |
| **Total** | | **50** | **53** | **33 unit and 20 integration cases** |

## Run the tests

Run these commands from the solution root with the .NET 10 SDK. Unit tests use TUnit and require no running database. Install the Aspire CLI for solution builds and integration testing with `dotnet tool install --global Aspire.Cli --version 17.0.0`.

Integration tests use TUnit.Aspire to start a PostgreSQL 16 container in a dedicated test AppHost. They require a running container engine that supports Linux containers. CI runs unit tests on Windows, macOS, and Linux and integration tests on Ubuntu.

| Task | Command |
| --- | --- |
| Run both suites | `dotnet test` |
| Run unit tests | `dotnet test --project tests/Nodsoft.AspNetCore.SignalR.PostgreSQL.Tests` |
| Run integration tests | `dotnet test --project tests/Nodsoft.AspNetCore.SignalR.PostgreSQL.IntegrationTests` |
| List the cases without running them | `dotnet test --list-tests` |

The solution selects Microsoft.Testing.Platform through [`global.json`](../global.json). See [the Microsoft.Testing.Platform CLI reference](https://learn.microsoft.com/dotnet/core/tools/dotnet-test-mtp) for additional runner options.

If Aspire cannot locate DCP or the dashboard binaries, set `AspireCliBundlePath` to the installed Aspire bundle directory before building or running `dotnet test`. See [Aspire's AppHost configuration guide](https://aspire.dev/get-started/aspire-sdk/).

If multiple container engines are installed, set `ASPIRE_CONTAINER_RUNTIME` to select one. For example, set it to `docker` to use Docker.

If test discovery fails because TUnit cannot bind its loopback telemetry listener, set `TUNIT_OTEL_RECEIVER=0` for that run. See [TUnit's distributed tracing guide](https://tunit.dev/docs/guides/distributed-tracing/).

## Unit test methods

### `PostgreSqlHubLifetimeManagerTests`

- `Constructor_ThrowsInvalidOperationException_WhenNeitherDataSourceNorConnectionStringIsConfigured`
- `Constructor_UsesDataSource_WhenDataSourceIsProvided`
- `Constructor_UsesConnectionString_WhenConnectionStringIsProvided`
- `OnConnectedAsync_TracksConnection`
- `OnConnectedAsync_WithUserIdentifier_TracksUserConnection`
- `OnDisconnectedAsync_RemovesConnectionFromTracker`
- `OnDisconnectedAsync_RemovesConnectionFromUserTracker`
- `OnDisconnectedAsync_RemovesConnectionFromAllGroups`
- `AddToGroupAsync_AddsConnectionToGroup`
- `AddToGroupAsync_IgnoresUnknownConnection`
- `RemoveFromGroupAsync_RemovesConnectionFromGroup`
- `RemoveFromGroupAsync_IgnoresUnknownGroup`
- `DeliverToAll_DeliversToAllTrackedConnections`
- `DeliverToAll_ExcludesSpecifiedConnectionIds`
- `DeliverToConnection_DeliversToCorrectConnection`
- `DeliverToConnection_IgnoresUnknownConnectionId`
- `DeliverToGroup_DeliversToAllGroupMembers`
- `DeliverToGroup_ExcludesSpecifiedConnectionIds`
- `DeliverToUser_DeliversToAllConnectionsOfUser`
- `DeliverToUser_IgnoresUnknownUserId`
- `DeliverToConnection_DeliveredInvocationMessage_HasCorrectMethodNameAndArgs`

### `PostgreSqlSignalRBuilderExtensionsTests`

- `AddPostgreSqlBackplane_DataSource_Throws_WhenBuilderIsNull`
- `AddPostgreSqlBackplane_DataSource_Throws_WhenDataSourceIsNull`
- `AddPostgreSqlBackplane_DataSource_RegistersHubLifetimeManager`
- `AddPostgreSqlBackplane_ConnectionString_Throws_WhenBuilderIsNull`
- `AddPostgreSqlBackplane_ConnectionString_Throws_WhenConnectionStringIsNullOrWhiteSpace` (three cases with `null`, `""`, and `"   "`)
- `AddPostgreSqlBackplane_ConnectionString_RegistersHubLifetimeManager`
- `AddPostgreSqlBackplane_Action_Throws_WhenBuilderIsNull`
- `AddPostgreSqlBackplane_Action_Throws_WhenActionIsNull`
- `AddPostgreSqlBackplane_Action_RegistersHubLifetimeManager`
- `AddPostgreSqlBackplane_RegistersOpenGenericLifetimeManager`

## Integration test methods

### `PostgreSqlBackplaneIntegrationTests`

- `SendAllAsync_DeliversToAllLocalConnections`
- `SendAllExceptAsync_ExcludesSpecifiedConnections`
- `SendConnectionAsync_DeliversToSpecificConnection`
- `SendConnectionsAsync_DeliversToMultipleSpecificConnections`
- `SendGroupAsync_DeliversToGroupMembers`
- `SendGroupExceptAsync_ExcludesSpecifiedConnections`
- `SendGroupsAsync_DeliversToMultipleGroups`
- `SendUserAsync_DeliversToAllConnectionsOfUser`
- `SendUsersAsync_DeliversToMultipleUsers`
- `CrossInstance_SendAllAsync_DeliversToBothInstances`
- `CrossInstance_SendConnectionAsync_OnlyDeliveredOnHoldingInstance`
- `CrossInstance_SendGroupAsync_DeliversToGroupOnBothInstances`
- `SendAllAsync_DeliveredMessage_CarriesCorrectMethodNameAndArgs`

### `PostgreSqlOutboxTransportTests`

- `SerializedByteBoundary_SelectsExpectedTransport` (7,500 and 7,501 serialized bytes)
- `PayloadOverEightKiB_RoundTripsExactlyToClientsOnBothInstances`

### `PostgreSqlOutboxLifecycleTests`

The delayed-read and shutdown tests characterize the current ordering and cleanup behavior.

- `OutboxTable_IsCreatedAsUnlogged`
- `DelayedOutboxRead_AllowsLaterInlineMessageToArriveFirst`
- `PublisherShutdown_DeletesUnexpiredRowBeforeDelayedRead`
- `ListenerReconnect_ReceivesNewOutboxMessage`
