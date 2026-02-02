using System;
using System.Text;
using System.IO;
using System.Threading;
using System.Collections.Generic;
using System.Xml;
using RabbitMQ.Client;
using Newtonsoft.Json;
using Formatting = Newtonsoft.Json.Formatting;

namespace PrismRabbitMQConsumer
{
    class Program
    {
        // ================= RABBITMQ =================
        private const string HOST = "localhost";
        private const int PORT = 5672;
        private const string USER = "prismguest";
        private const string PASSWORD = "prismguest";
        private const string VHOST = "/";
        private const string EXCHANGE = "prism.orders";
        private const string ROUTING_KEY = "zetpy.download";
        private const string QUEUE = "prism.order.download";
        private const string DLX = "prism.orders.dlq";
        private const string DLQ = "prism.order.download.dlq";

        // ================= STORAGE FILES =================
        private const string PENDING_FILE = "pending_storage.json";
        private const string FAILED_FILE = "failed_storage.json";
        private const string ORDER_FILE = "orders_storage.json";
        private const string LOG_FILE = "transaction_log.txt";

        private static readonly object storageLock = new object();
        private static readonly object logLock = new object();

        private const int MAX_RETRIES = 3;
        private static readonly Random rnd = new Random();

        static void Main()
        {
            Console.WriteLine("Prism RabbitMQ Consumer Started");
            ConsumerLoop();
        }

        // ================= CONSUMER =================
        static void ConsumerLoop()
        {
            var factory = CreateFactory();
            var conn = factory.CreateConnection();
            var channel = conn.CreateModel();

            channel.ExchangeDeclare(EXCHANGE, ExchangeType.Direct, true);
            channel.ExchangeDeclare(DLX, ExchangeType.Fanout, true);

            var queueArgs = new Dictionary<string, object>
            {
                { "x-dead-letter-exchange", DLX }
            };

            channel.QueueDeclare(QUEUE, true, false, false, queueArgs);
            channel.QueueBind(QUEUE, EXCHANGE, ROUTING_KEY);

            channel.QueueDeclare(DLQ, true, false, false, null);
            channel.QueueBind(DLQ, DLX, "");

            channel.BasicQos(0, 1, false);

            while (true)
            {
                var pendingStorage = LoadStorage(PENDING_FILE);
                var failedStorage = LoadStorage(FAILED_FILE);
                var orderStorage = LoadStorage(ORDER_FILE);

                if (pendingStorage.Count == 0 && failedStorage.Count > 0)
                {
                    foreach (var f in failedStorage)
                        pendingStorage[f.Key] =
                            new string[] { "PENDING", DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss") };

                    failedStorage.Clear();
                    SaveStorage(PENDING_FILE, pendingStorage);
                    SaveStorage(FAILED_FILE, failedStorage);
                }

                foreach (var orderId in new List<string>(pendingStorage.Keys))
                {
                    var order = GenerateOrderFromId(orderId);
                    Log("Processing " + order.OrderId);

                    bool success = ProcessOrder(order);

                    lock (storageLock)
                    {
                        if (success)
                        {
                            orderStorage[order.OrderId] =
                                new string[] { "PUBLISH", DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss") };
                            SaveStorage(ORDER_FILE, orderStorage);
                        }
                        else
                        {
                            failedStorage[order.OrderId] =
                                new string[] { "FAILED", DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss") };
                            SaveStorage(FAILED_FILE, failedStorage);
                        }

                        pendingStorage.Remove(order.OrderId);
                        SaveStorage(PENDING_FILE, pendingStorage);
                    }

                    if (orderStorage.Count >= 3)
                        break;
                }

                Thread.Sleep(3000);
            }
        }

        // ================= PROCESS =================
        static bool ProcessOrder(Order order)
        {
            int retries = 0;
            double stepPercentage = 0.2;

            while (retries < MAX_RETRIES)
            {
                try
                {
                    int roll = rnd.Next(1, 101);
                    if (roll <= stepPercentage * 100)
                        throw new Exception("Simulated failure");

                    PrismApi.CreateTransaction(order);
                    PrismApi.PublishDocument(Guid.NewGuid().ToString());

                    Log("Order processed: " + order.OrderId);
                    return true;
                }
                catch (Exception ex)
                {
                    retries++;
                    Log($"Error {order.OrderId}: {ex.Message} Retry {retries}/{MAX_RETRIES}");
                }
            }

            Log("Order failed: " + order.OrderId);
            return false;
        }

        // ================= HELPERS =================
        static Order GenerateOrderFromId(string orderId)
        {
            return new Order { OrderId = orderId };
        }

        static ConnectionFactory CreateFactory()
        {
            return new ConnectionFactory
            {
                HostName = HOST,
                Port = PORT,
                UserName = USER,
                Password = PASSWORD,
                VirtualHost = VHOST
            };
        }

        static Dictionary<string, string[]> LoadStorage(string file)
        {
            return File.Exists(file)
                ? JsonConvert.DeserializeObject<Dictionary<string, string[]>>(File.ReadAllText(file))
                : new Dictionary<string, string[]>();
        }

        static void SaveStorage(string file, Dictionary<string, string[]> data)
        {
            File.WriteAllText(file, JsonConvert.SerializeObject(data, Formatting.Indented));
        }

        static void Log(string message)
        {
            string log = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] {message}";
            Console.WriteLine(log);
            lock (logLock)
            {
                File.AppendAllText(LOG_FILE, log + Environment.NewLine);
            }
        }

        // ================= MODELS =================
        class Order
        {
            public string OrderId;
        }

        static class PrismApi
        {
            public static void CreateTransaction(Order o)
            {
                Program.Log("CreateTransaction " + o.OrderId);
            }

            public static void PublishDocument(string d)
            {
                Program.Log("PublishDocument " + d);
            }
        }
    }
}
