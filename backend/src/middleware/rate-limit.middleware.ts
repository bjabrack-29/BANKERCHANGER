import type { Request, Response, NextFunction } from 'express';
import { redis } from '../services/cache.service';
import { incrWithExpire } from '../services/redis-lua';
import { AppError } from '../utils/AppError';
import { logger } from '../utils/logger';

export interface RateLimitOptions {
  windowMs: number;
  max: number;
  keyBy: 'ip' | 'userId';
}

const inMemoryCounters = new Map<string, { count: number; resetAt: number }>();

function inMemoryCheck(key: string, max: number, windowMs: number): boolean {
  const now = Date.now();
  let entry = inMemoryCounters.get(key);
  if (!entry || now > entry.resetAt) {
    entry = { count: 0, resetAt: now + windowMs };
    inMemoryCounters.set(key, entry);
  }
  entry.count++;
  if (inMemoryCounters.size > 10_000) {
    const cutoff = Date.now();
    for (const [k, v] of inMemoryCounters) {
      if (cutoff > v.resetAt) inMemoryCounters.delete(k);
    }
  }
  return entry.count > max;
}

export function rateLimit(opts: RateLimitOptions) {
  const windowSec = Math.ceil(opts.windowMs / 1000);

  return async (req: Request, _res: Response, next: NextFunction): Promise<void> => {
    const id =
      opts.keyBy === 'userId'
        ? (req as Request & { user?: { id: string } }).user?.id ?? req.ip
        : req.ip;

    const key = `rl:${req.path}:${id}`;

    try {
      const count = await incrWithExpire(redis, key, windowSec);

      if (count > opts.max) {
        const ttl = await redis.ttl(key);
        (_res as Response).set('Retry-After', String(ttl));
        return next(new AppError(429, 'Too Many Requests'));
      }
    } catch (err) {
      logger.warn({ err, key }, 'rateLimit: Redis unavailable, falling back to in-memory counter');
      if (inMemoryCheck(key, opts.max, opts.windowMs)) {
        return next(new AppError(429, 'Too Many Requests'));
      }
    }

    next();
  };
}
