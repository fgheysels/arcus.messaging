using System;
using System.Threading;
using System.Threading.Tasks;
using Azure.Messaging.ServiceBus;

namespace Arcus.Messaging.Tests.Unit.MessagePump.Fixture
{
    /// <summary>
    /// Represents an in-memory session receiver for testing session lock renewal.
    /// </summary>
    public class StubServiceBusSessionReceiver : ServiceBusSessionReceiver
    {
        /// <summary>
        /// Gets the fully-qualified namespace of the simulated Azure Service Bus resource.
        /// </summary>
        /// <remarks>
        ///     Overridden because the base implementation requires an active connection.
        /// </remarks>
        public override string FullyQualifiedNamespace { get; } = "stub.servicebus.windows.net";

        /// <summary>
        /// Gets the entity path of the simulated Azure Service Bus resource.
        /// </summary>
        /// <remarks>
        ///     Overridden because the base implementation requires an active connection.
        /// </remarks>
        public override string EntityPath { get; } = "stub-entity";

        /// <summary>
        /// Gets or sets the simulated session lock expiry.
        /// </summary>
        public DateTimeOffset CurrentSessionLockedUntil { get; set; }

        /// <summary>
        /// Gets the current simulated session lock expiry.
        /// </summary>
        public override DateTimeOffset SessionLockedUntil => CurrentSessionLockedUntil;

        /// <summary>
        /// Gets the number of session lock renewal attempts.
        /// </summary>
        public int SessionRenewalCount { get; private set; }

        /// <summary>
        /// Gets the cancellation token passed to the most recent session lock renewal.
        /// </summary>
        public CancellationToken SessionRenewalToken { get; private set; }

        /// <summary>
        /// Gets the number of message lock renewal attempts.
        /// </summary>
        public int MessageLockRenewalCount { get; private set; }

        /// <summary>
        /// Gets or sets the hook that returns the renewed session lock expiry.
        /// </summary>
        public Func<CancellationToken, Task<DateTimeOffset>> OnRenewingSessionLockAsync { get; set; } =
            _ => throw new InvalidOperationException("Session lock renewal has not been configured.");

        public override async Task RenewSessionLockAsync(CancellationToken cancellationToken = default)
        {
            SessionRenewalCount++;
            SessionRenewalToken = cancellationToken;
            CurrentSessionLockedUntil = await OnRenewingSessionLockAsync(cancellationToken);
        }

        public override Task RenewMessageLockAsync(ServiceBusReceivedMessage message, CancellationToken cancellationToken = default)
        {
            MessageLockRenewalCount++;
            throw new InvalidOperationException("Message lock renewal is not supported for session receivers.");
        }
    }
}
