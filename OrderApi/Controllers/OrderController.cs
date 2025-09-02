using Microsoft.AspNetCore.Mvc;
using OrderApi.OrderServices;
using Shared;

namespace OrderApi.Controllers
{
    [ApiController]
    [Route("[controller]")]
    public class OrderController(IOrderService orderService) : ControllerBase
    {
        [HttpGet("start-consuming-service")]

        public async Task<IActionResult> StartService()
        {
            await orderService.StartConsumingService();
            return NoContent();
        }

        [HttpGet("get-product")]

        public IActionResult GetProduct()
        {
            var product = orderService.GetProducts();
            return Ok(product);
        }

        [HttpPost("add-order")]
        public IActionResult AddOrder(Order order)
        {
            orderService.AddOrder(order);
            return Ok("order placed");
        }

        [HttpGet("order-summery")]

        public IActionResult GetOrderSummery() => Ok(orderService.GetOrderSummery());
    }
}
