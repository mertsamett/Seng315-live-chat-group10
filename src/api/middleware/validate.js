'use strict';

// API layer - validation middleware.
// validate(schema, 'body' | 'params' | 'query') checks the request part,
// replaces it with the cleaned value and rejects invalid input with 400.
const { badRequest } = require('../errors');

function validate(schema, source = 'body') {
  return (req, res, next) => {
    const { value, error } = schema.validate(req[source] || {}, {
      abortEarly: false,
      stripUnknown: true,
      convert: true,
    });
    if (error) {
      const details = error.details.map((d) => ({ field: d.path.join('.'), message: d.message.replace(/"/g, '') }));
      return next(badRequest(`Invalid request ${source}`, details));
    }
    if (source === 'query') {
      // req.query is a getter in Express 5 and can be read-only; keep the clean copy separately.
      req.validatedQuery = value;
    } else {
      req[source] = value;
    }
    return next();
  };
}

module.exports = { validate };
