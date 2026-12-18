using System;
using System.Threading;
using System.Threading.Tasks;
using Arcus.Messaging.Abstractions.ServiceBus;
using Arcus.Messaging.ServiceBus;
using Arcus.Messaging.Tests.Unit.MessagePump.Fixture;
using Azure.Messaging.ServiceBus;
using Moq;
using Xunit;

namespace Arcus.Messaging.Tests.Unit.MessageHandling.ServiceBus
{
    public class ServiceBusMessageContextTests
    {
        [Fact]
        public async Task RenewMessageLockAsync_WithReceiver_RenewsReceivedMessageLock()
        {
            // Arrange
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: $"message-id-{Guid.NewGuid()}",
                lockedUntil: initialExpiry);
            int renewalCount = 0;
            ServiceBusReceivedMessage renewedMessage = null;
            CancellationToken renewalToken = default;
            var receiver = new StubServiceBusReceiver(() => message)
            {
                OnRenewingMessageLockAsync = (receivedMessage, token) =>
                {
                    renewalCount++;
                    renewedMessage = receivedMessage;
                    renewalToken = token;
                    // The SDK stores the lock expiry in this AMQP message annotation.
                    receivedMessage.GetRawAmqpMessage().MessageAnnotations["x-opt-locked-until"] = renewedExpiry.UtcDateTime;
                    return Task.CompletedTask;
                }
            };
            using var cancellation = new CancellationTokenSource();

            ServiceBusMessageContext context = ServiceBusMessageContext.Create(
                $"job-id-{Guid.NewGuid()}",
                ServiceBusEntityType.Queue,
                receiver,
                message);
            var legacyContext = new AzureServiceBusMessageContext(context);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);

            // Act
            await context.RenewMessageLockAsync(cancellation.Token);

            // Assert
            Assert.Equal(1, renewalCount);
            Assert.Same(message, renewedMessage);
            Assert.Equal(cancellation.Token, renewalToken);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
            Assert.Equal(renewedExpiry, legacyContext.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WithSessionReceiver_TracksSessionExpiry()
        {
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset expiry = initialExpiry;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: "message-id",
                lockedUntil: initialExpiry.AddMinutes(-1));
            var receiver = new Mock<ServiceBusSessionReceiver>();
            receiver.SetupGet(r => r.SessionLockedUntil).Returns(() => expiry);
            receiver.Setup(r => r.RenewSessionLockAsync(CancellationToken.None))
                    .Callback(() => expiry = renewedExpiry)
                    .Returns(Task.CompletedTask);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, receiver.Object, message);
            var legacyContext = new AzureServiceBusMessageContext(context);

            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
            await context.RenewMessageLockAsync(CancellationToken.None);

            receiver.Verify(r => r.RenewSessionLockAsync(CancellationToken.None), Times.Once);
            receiver.Verify(r => r.RenewMessageLockAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<CancellationToken>()), Times.Never);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
            Assert.Equal(renewedExpiry, legacyContext.SystemProperties.LockedUntil);

            expiry = renewedExpiry.AddMinutes(1);
            Assert.Equal(expiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WhenSessionReceiverRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "message-id");
            var receiver = new Mock<ServiceBusSessionReceiver>();
            receiver.SetupGet(r => r.SessionLockedUntil).Returns(initialExpiry);
            var expected = new InvalidOperationException("Session renewal failed");
            receiver.Setup(r => r.RenewSessionLockAsync(CancellationToken.None)).ThrowsAsync(expected);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, receiver.Object, message);

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WithSession_TracksSessionExpiry()
        {
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            DateTimeOffset expiry = initialExpiry;
            DateTimeOffset renewedExpiry = initialExpiry.AddMinutes(1);
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: $"message-id-{Guid.NewGuid()}",
                lockedUntil: initialExpiry.AddMinutes(-1));
            var receiver = new Mock<ServiceBusSessionReceiver>();
            receiver.SetupGet(r => r.SessionLockedUntil).Returns(() => expiry);
            receiver.Setup(r => r.RenewSessionLockAsync(CancellationToken.None))
                    .Callback(() => expiry = renewedExpiry)
                    .Returns(Task.CompletedTask);
            var eventArgs = new ProcessSessionMessageEventArgs(message, receiver.Object, CancellationToken.None);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, eventArgs);
            var legacyContext = new AzureServiceBusMessageContext(context);

            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
            await context.RenewMessageLockAsync(CancellationToken.None);

            receiver.Verify(r => r.RenewSessionLockAsync(CancellationToken.None), Times.Once);
            Assert.Equal(renewedExpiry, context.SystemProperties.LockedUntil);
            Assert.Equal(renewedExpiry, legacyContext.SystemProperties.LockedUntil);

            expiry = renewedExpiry.AddMinutes(1);
            Assert.Equal(expiry, context.SystemProperties.LockedUntil);
            Assert.Equal(expiry, legacyContext.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WhenRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(
                messageId: "message-id",
                lockedUntil: initialExpiry);
            var receiver = new Mock<ServiceBusReceiver>();
            var expected = new InvalidOperationException("Renewal failed");
            receiver.Setup(r => r.RenewMessageLockAsync(message, CancellationToken.None))
                    .ThrowsAsync(expected);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, receiver.Object, message);

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }

        [Fact]
        public async Task RenewMessageLockAsync_WhenSessionRenewalFails_PropagatesErrorAndKeepsExpiry()
        {
            DateTimeOffset initialExpiry = DateTimeOffset.UtcNow;
            ServiceBusReceivedMessage message = ServiceBusModelFactory.ServiceBusReceivedMessage(messageId: "message-id");
            var receiver = new Mock<ServiceBusSessionReceiver>();
            receiver.SetupGet(r => r.SessionLockedUntil).Returns(initialExpiry);
            var expected = new InvalidOperationException("Session renewal failed");
            receiver.Setup(r => r.RenewSessionLockAsync(CancellationToken.None)).ThrowsAsync(expected);
            var eventArgs = new ProcessSessionMessageEventArgs(message, receiver.Object, CancellationToken.None);
            ServiceBusMessageContext context = ServiceBusMessageContext.Create("job-id", ServiceBusEntityType.Queue, eventArgs);

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(() => context.RenewMessageLockAsync(CancellationToken.None));

            Assert.Same(expected, exception);
            Assert.Equal(initialExpiry, context.SystemProperties.LockedUntil);
        }
    }
}
