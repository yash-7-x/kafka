const { createLogger } = require('../utils/logger');
const { AppError } = require('../utils/errors');

const logger = createLogger('http');

function notFoundMiddleware(req, res) {
  res.status(404).json({
    error: 'Not found',
    path: req.path,
  });
}

function errorMiddleware(err, req, res, next) {
  if (res.headersSent) {
    next(err);
    return;
  }

  if (err && (err.type === 'entity.parse.failed' || (err instanceof SyntaxError && err.status === 400))) {
    res.status(400).json({
      error: 'Request body must be valid JSON',
    });
    return;
  }

  if (err instanceof AppError) {
    logger.warn('request rejected', {
      statusCode: err.statusCode,
      path: req.path,
      error: err.message,
    });
    res.status(err.statusCode).json({
      error: err.message,
      ...(err.details ? { details: err.details } : {}),
    });
    return;
  }

  logger.error('request failed', {
    path: req.path,
    error: err ? err.message : 'Unknown error',
  });

  res.status(500).json({
    error: 'Internal server error',
  });
}

module.exports = {
  notFoundMiddleware,
  errorMiddleware,
};
