const express = require('express');

function createOrderRouter({ orderService }) {
  const router = express.Router();

  router.post('/orders', async (req, res, next) => {
    try {
      const result = await orderService.createOrder(req.body);
      res.status(202).json(result);
    } catch (error) {
      next(error);
    }
  });

  return router;
}

module.exports = {
  createOrderRouter,
};
