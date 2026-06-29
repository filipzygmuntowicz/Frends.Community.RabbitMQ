using RabbitMQ.Stream.Client;
using RabbitMQ.Stream.Client.Reliable;
using System;
using System.Buffers;
using System.Collections.Generic;
using System.ComponentModel;
using System.Net;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

// ============================================================
//  RabbitMQ Demo – Streams (Send & Receive)
// ============================================================
//
//  Prerequisites:
//    • RabbitMQ server running on localhost:5552 (stream port)
//      (easiest way: docker run -d --name rabbitmq -p 5672:5672 -p 5552:5552 -p 15672:15672
//       -e RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS="-rabbitmq_stream advertised_host localhost"
//       rabbitmq:4-management
//       then enable the stream plugin: docker exec rabbitmq rabbitmq-plugins enable rabbitmq_stream)
//    • Default credentials: guest / guest
// ============================================================

namespace Frends.Community.RabbitMQWithStreams
{

    public class RrabbitMqStreams
    {
        private static StreamSystem _streamSystem = null;
        private static readonly SemaphoreSlim _connectionLock = new SemaphoreSlim(1, 1);

        private static async Task OpenConnection(string streamName, string hostName, string userName, string password)
        {
            await _connectionLock.WaitAsync();
            try
            {
                if (_streamSystem == null)
                {
                    var endpoint = new IPEndPoint(IPAddress.Parse(hostName), 5552);
                    _streamSystem = await StreamSystem.Create(new StreamSystemConfig
                    {
                        UserName = userName,
                        Password = password,
                        Endpoints = new List<EndPoint> { endpoint },
                        AddressResolver = new AddressResolver(endpoint),
                        ClientProvidedName = "StreamDemo"
                    });
                }

                await _streamSystem.CreateStream(new StreamSpec(streamName)
                {
                    MaxLengthBytes = 200_000_000
                });
            }
            finally
            {
                _connectionLock.Release();
            }
        }

        public static async Task<Output> ReadMessage([PropertyTab] ReadStreamInputParams inputParams)
        {
            await OpenConnection(inputParams.StreamName, inputParams.HostName, inputParams.UserName, inputParams.Password);
            var output = new Output();

            var streamStats = await _streamSystem.StreamStats(inputParams.StreamName);
            ulong lastOffset = 0;
            try
            {
                // Get the last offset of the stream, if the stream is empty, this will throw an exception, so we catch it and return an empty output.
                lastOffset = streamStats.CommittedChunkId();
            }
            catch (Exception ex)
            {
                return output;
            }
            var timestampTcs = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
            var latestConsumer = await Consumer.Create(new ConsumerConfig(_streamSystem, inputParams.StreamName)
            {
                OffsetSpec = new OffsetTypeOffset(lastOffset),
                MessageHandler = async (stream, consumer, context, message) =>
                {
                    timestampTcs.TrySetResult(context.Timestamp);
                }
            });
            await timestampTcs.Task;

            await latestConsumer.Close();
            var latestTimeStamp = timestampTcs.Task.Result;
            if (inputParams.OffsetTimestamp.HasValue && inputParams.OffsetTimestamp.Value.ToUnixTimeSeconds() > latestTimeStamp.TotalSeconds)
            {
                return output;
            }
            var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumer = await Consumer.Create(new ConsumerConfig(_streamSystem, inputParams.StreamName)
            {
                OffsetSpec = inputParams.OffsetTimestamp.HasValue ? new OffsetTypeTimestamp(inputParams.OffsetTimestamp.Value) : new OffsetTypeFirst(),
                MessageHandler = async (stream, consumer, context, message) =>
                {
                    var body = Encoding.UTF8.GetString(message.Data.Contents.ToArray());
                    output.Messages.Add(new Message
                    {
                        Data = body,
                    });

                    if (context.Offset >= lastOffset)
                    {
                        tcs.TrySetResult(true);
                    }
                }
            });

            await tcs.Task;
            await consumer.Close();
            return output;
        }

        public static async Task<bool> WriteMessage([PropertyTab] WriteStreamInputParams inputParams)
        {
            await OpenConnection(inputParams.StreamName, inputParams.HostName, inputParams.UserName, inputParams.Password);
            var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var producer = await Producer.Create(new ProducerConfig(_streamSystem, inputParams.StreamName)
            {
                ClientProvidedName = "StreamProducer",
                ConfirmationHandler = confirmation =>
                {
                    if (confirmation.Status == ConfirmationStatus.Confirmed)
                        tcs.TrySetResult(true);
                    else
                        tcs.TrySetException(new Exception($"Message not confirmed: {confirmation.Status}"));
                    return Task.CompletedTask;
                }
            });
            var message = new global::RabbitMQ.Stream.Client.Message(inputParams.Data);
            await producer.Send(message);
            var confirmed = await tcs.Task;
            await producer.Close();
            return confirmed;
        }

        public static async Task<bool> WriteMessageString([PropertyTab] WriteStreamInputParamsString inputParams)
        {
            var input = new WriteStreamInputParams
            {
                ConnectWithURI = inputParams.ConnectWithURI,
                Data = Encoding.UTF8.GetBytes(inputParams.Data),
                HostName = inputParams.HostName,
                StreamName = inputParams.StreamName,
                UserName = inputParams.UserName,
                Password = inputParams.Password
            };
            return await WriteMessage(input);
        }
    }
}
