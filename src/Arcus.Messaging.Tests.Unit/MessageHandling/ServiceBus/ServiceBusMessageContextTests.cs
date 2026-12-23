using System;
using System.Threading;
using System.Threading.Tasks;
using Arcus.Messaging.Abstractions.ServiceBus;
using Arcus.Messaging.ServiceBus;
using Arcus.Messaging.Tests.Unit.MessagePump.Fixture;
using Azure.Messaging.ServiceBus;
using Bogus;
using Xunit;

namespace Arcus.Messaging.Tests.Unit.MessageHandling.ServiceBus
{
    public class ServiceBusMessageContextTests
    {
        private static readonly Faker Bogus = new();

        [Fact]
        public async Task RenewMessageLock_WithReceiver_RenewsReceivedMessageLock()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = CreateMessage(lockedUntil: initialExpiry);
            var receiver = new StubServiceBusReceiver(() => message)
            {
                OnRenewingMessageLockAsync = (_, _) => Task.FromResult(renewedExpiry)
            };
            using var cancellation = new CancellationTokenSource();
            ServiceBusMessageContext context = CreateContext(receiver, message);
            var initialLockedUntil = context.SystemProperties.LockedUntil;

            // Act
            await context.RenewMessageLockAsync(cancellation.Token);

            // Assert
            Assert.True(receiver.MessageLockRenewalCount == 1, $"The message lock should be renewed once, but was renewed {receiver.MessageLockRenewalCount} times.");
            Assert.Same(message, receiver.MessageForLockRenewal);
            Assert.Equal(cancellation.Token, receiver.MessageLockRenewalToken);
            Assert.Equal(initialExpiry, initialLockedUntil);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLock_ViaSessionReceiver_TracksSessionExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = CreateMessage(lockedUntil: initialExpiry.AddMinutes(-1));
            var receiver = CreateSessionReceiver(initialExpiry, renewedExpiry);
            ServiceBusMessageContext context = CreateContext(receiver, message);
            var initialLockedUntil = context.SystemProperties.LockedUntil;

            // Act
            await context.RenewMessageLockAsync(CancellationToken.None);

            // Assert
            Assert.True(receiver.SessionRenewalCount == 1, $"The session lock should be renewed once, but was renewed {receiver.SessionRenewalCount} times.");
            Assert.Equal(CancellationToken.None, receiver.SessionRenewalToken);
            Assert.True(receiver.MessageLockRenewalCount == 0, $"The message lock should not be renewed for a session receiver, but was renewed {receiver.MessageLockRenewalCount} times.");
            Assert.Equal(initialExpiry, initialLockedUntil);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLock_ViaSessionReceiverWhenRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = CreateMessage();
            var expected = new InvalidOperationException("Session renewal failed");
            var receiver = new StubServiceBusSessionReceiver
            {
                CurrentSessionLockedUntil = initialExpiry,
                OnRenewingSessionLockAsync = _ => Task.FromException<DateTimeOffset>(expected)
            };
            ServiceBusMessageContext context = CreateContext(receiver, message);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            // Assert
            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLock_ViaSessionEventArgs_TracksSessionExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = CreateMessage(lockedUntil: initialExpiry.AddMinutes(-1));
            var receiver = CreateSessionReceiver(initialExpiry, renewedExpiry);
            var eventArgs = new ProcessSessionMessageEventArgs(message, receiver, CancellationToken.None);
            ServiceBusMessageContext context = CreateContext(eventArgs);
            var initialLockedUntil = context.SystemProperties.LockedUntil;

            // Act
            await context.RenewMessageLockAsync(CancellationToken.None);

            // Assert
            Assert.True(receiver.SessionRenewalCount == 1, $"The session lock should be renewed once, but was renewed {receiver.SessionRenewalCount} times.");
            Assert.Equal(CancellationToken.None, receiver.SessionRenewalToken);
            Assert.Equal(initialExpiry, initialLockedUntil);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLock_WhenRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = CreateMessage(lockedUntil: initialExpiry);
            var expected = new InvalidOperationException("Renewal failed");
            var receiver = new StubServiceBusReceiver(() => message)
            {
                OnRenewingMessageLockAsync = (_, _) => Task.FromException<DateTimeOffset>(expected)
            };
            ServiceBusMessageContext context = CreateContext(receiver, message);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            // Assert
            Assert.Same(expected, exception);
            Assert.Same(message, receiver.MessageForLockRenewal);
            Assert.Equal(CancellationToken.None, receiver.MessageLockRenewalToken);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLock_ViaSessionEventArgsWhenRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = CreateMessage();
            var expected = new InvalidOperationException("Session renewal failed");
            var receiver = new StubServiceBusSessionReceiver
            {
                CurrentSessionLockedUntil = initialExpiry,
                OnRenewingSessionLockAsync = _ => Task.FromException<DateTimeOffset>(expected)
            };
            var eventArgs = new ProcessSessionMessageEventArgs(message, receiver, CancellationToken.None);
            ServiceBusMessageContext context = CreateContext(eventArgs);

            // Act
            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            // Assert
            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        private static ServiceBusReceivedMessage CreateMessage(DateTimeOffset lockedUntil = default)
        {
            return ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: Bogus.Random.Guid().ToString(),
                lockedUntil: lockedUntil);
        }

        private static ServiceBusMessageContext CreateContext(ServiceBusReceiver receiver, ServiceBusReceivedMessage message)
        {
            return ServiceBusMessageContext.Create(Bogus.Random.Guid().ToString(), Bogus.PickRandom<ServiceBusEntityType>(), receiver, message);
        }

        private static ServiceBusMessageContext CreateContext(ProcessSessionMessageEventArgs eventArgs)
        {
            return ServiceBusMessageContext.Create(Bogus.Random.Guid().ToString(), Bogus.PickRandom<ServiceBusEntityType>(), eventArgs);
        }

        private static StubServiceBusSessionReceiver CreateSessionReceiver(DateTimeOffset initialExpiry, DateTimeOffset renewedExpiry)
        {
            return new StubServiceBusSessionReceiver
            {
                CurrentSessionLockedUntil = initialExpiry,
                OnRenewingSessionLockAsync = _ => Task.FromResult(renewedExpiry)
            };
        }
    }
}
