using System;
using System.IO;
using System.Threading;
using System.Collections.Generic;
using RabbitMQ.Client;
using System.Xml;
using Newtonsoft.Json;

namespace PrismRabbitMQProducer
{
    class Program
    {
        private const string HOST = "localhost";
        private const int PORT = 5672;
        private const string USER = "prismguest";
        private const string PASSWORD = "prismguest";
        private const string VHOST = "/";
        private const string EXCHANGE = "prism.orders";

        private const string PENDING_FILE = "pending_storage.json";
        private const string LOG_FILE = "transaction_log.txt";

        private static readonly object storageLock = new object();
        private static readonly object logLock = new object();
        private static readonly Random rnd = new Random();

        static void Main()
        {
            Console.WriteLine("PRODUCER STARTED");
            ProducerLoop();
        }

        static void ProducerLoop()
        {
            var factory = CreateFactory();
            using (var conn = factory.CreateConnection())
            using (var channel = conn.CreateModel())
            {
                channel.ExchangeDeclare(EXCHANGE, ExchangeType.Direct, true);

                while (true)
                {
                    var orders = GenerateRandomOrders();
                    var pending = LoadStorage(PENDING_FILE);

                    foreach (var o in orders)
                    {
                        lock (storageLock)
                        {
                            if (pending.ContainsKey(o.OrderId))
                                continue;

                            pending[o.OrderId] = new string[]
                            {
                                "PENDING",
                                DateTime.Now.ToString("yyyy-MM-dd HH:mm:ss")
                            };

                            SaveStorage(PENDING_FILE, pending);
                            Log("Added PENDING: " + o.OrderId);
                        }
                    }

                    Thread.Sleep(10000);
                }
            }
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
            File.WriteAllText(
                file,
                JsonConvert.SerializeObject(data, Newtonsoft.Json.Formatting.Indented)
            );
        }

        static void Log(string msg)
        {
            var log = $"[{DateTime.Now:yyyy-MM-dd HH:mm:ss}] {msg}";
            Console.WriteLine(log);
            lock (logLock)
            {
                File.AppendAllText(LOG_FILE, log + Environment.NewLine);
            }
        }

        static List<Order> GenerateRandomOrders()
        {
            var list = new List<Order>();
            int count = rnd.Next(1, 4);

            for (int i = 0; i < count; i++)
            {
                list.Add(new Order
                {
                    OrderId = $"ORD-{DateTime.UtcNow.Ticks}-{rnd.Next(1000)}"
                });
            }

            return list;
        }

        class Order
        {
            public string OrderId;
        }
    }
}
