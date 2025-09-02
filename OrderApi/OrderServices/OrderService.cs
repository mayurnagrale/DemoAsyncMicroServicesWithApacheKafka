using Confluent.Kafka;
using Shared;
using System.Text.Json;
using static Confluent.Kafka.ConfigPropertyNames;

namespace OrderApi.OrderServices
{
    public class OrderService(IConsumer<Null,string> consumer) : IOrderService
    {
        private const string AddProductTopic = "add-product";
        private const string DeleteProductTopic = "delete-product-topic";

        public List<Product> Products { get; set; }
        public List<Order> Orders { get; set; }

        public async Task StartConsumingService()
        {
            Products = new List<Product>();
            await Task.Delay(10);
            consumer.Subscribe(new[] { AddProductTopic });
            
                var response = consumer.Consume(TimeSpan.FromSeconds(5));
            if (response == null) return;
                if (!string.IsNullOrEmpty(response.Message.Value))
                {
                    //check if topic = add product topic
                    if (response.Topic == AddProductTopic)
                    {
                        var product = JsonSerializer.Deserialize<Product>(response.Message.Value);
                        Products.Add(product);
                    }
                    else
                    {
                        Products.Remove(Products.FirstOrDefault(p => p.Id == int.Parse(response.Message.Value))!);
                    }

                    ConsoleProduct();
                }
            
        }

        private void ConsoleProduct()
        {
            Console.Clear();
            foreach(var product in Products)
            {
                Console.WriteLine($"ID: {product.Id}, Name : {product.Name}, Price : {product.Price}");
            }
        }

        public void AddOrder(Order order) => Orders.Add(order);

        public List<OrderSummery> GetOrderSummery()
        {
            var orderSummery = new List<OrderSummery>();
            foreach(var order in Orders)
            {
                orderSummery.Add(new OrderSummery()
                {
                    OrderId = order.Id,
                    ProductId = order.ProductId,
                    ProductName = Products.FirstOrDefault(p => p.Id == order.ProductId)!.Name,
                    ProductPrice = Products.FirstOrDefault(p => p.Id == order.ProductId)!.Price,
                    OrderQuantity = order.Quantity,

                });
            }
            return orderSummery;
        }

        public List<Product> GetProducts()=> Products;

    }
}
