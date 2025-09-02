using Confluent.Kafka;
using Shared;
using System.Text.Json;

namespace ProductApi.ProductServices
{
    class ProductService(IProducer<Null,string> producer) : IProductService
    {
        private List<Product> _products = [];
        public async Task AddProduct(Product product) { 
            _products.Add(product);
            var result = await producer.ProduceAsync("add-product", new Message<Null, string> {Value = JsonSerializer.Serialize(product) });
            if(result.Status != PersistenceStatus.Persisted)
            {
                //Get the last product
                var lastProduct = _products.Last();
                //Remove the last product
                _products.Remove(lastProduct);
            }
        }
        public async Task DeleteProduct(int id) {
            _products.Remove(_products.FirstOrDefault(p => p.Id == id)!);
            await producer.ProduceAsync("delete-product-topic", new Message<Null, string> { Value = id.ToString()});
        }
    }
}
