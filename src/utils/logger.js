const LEVELS = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

function createLogger(service) {
  function write(level, message, meta) {
    const configured = (process.env.LOG_LEVEL || 'info').toLowerCase();
    const threshold = LEVELS[configured] ?? LEVELS.info;
    if (LEVELS[level] < threshold) {
      return;
    }

    const entry = {
      timestamp: new Date().toISOString(),
      level,
      service,
      message,
    };

    if (meta && Object.keys(meta).length > 0) {
      entry.meta = meta;
    }

    const line = JSON.stringify(entry);
    if (level === 'error') {
      console.error(line);
    } else {
      console.log(line);
    }
  }

  return {
    debug(message, meta) {
      write('debug', message, meta);
    },
    info(message, meta) {
      write('info', message, meta);
    },
    warn(message, meta) {
      write('warn', message, meta);
    },
    error(message, meta) {
      write('error', message, meta);
    },
  };
}

module.exports = {
  createLogger,
};
