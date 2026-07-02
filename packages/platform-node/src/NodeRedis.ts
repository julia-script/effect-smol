/**
 * Node.js Redis integration backed by `ioredis`.
 *
 * This module maintains a scoped pool of `ioredis` clients and exposes it in
 * two forms: the generic `Redis` service and the {@link NodeRedis} service
 * for direct access to pooled clients. `layer` accepts ioredis options
 * directly, while `layerConfig` reads them from Effect config. Both layers
 * close the clients when the layer scope ends.
 *
 * @since 4.0.0
 */
import * as Config from "effect/Config"
import * as Context from "effect/Context"
import * as Duration from "effect/Duration"
import * as Effect from "effect/Effect"
import * as Fn from "effect/Function"
import * as Layer from "effect/Layer"
import * as Pool from "effect/Pool"
import type * as Scope from "effect/Scope"
import * as Redis from "effect/unstable/persistence/Redis"
import * as IoRedis from "ioredis"

/**
 * The ioredis client options, extended with the maximum number of pooled
 * clients.
 *
 * @category models
 * @since 4.0.0
 */
export type RedisOptions = IoRedis.RedisOptions & {
  readonly maxPoolSize?: number | undefined
}

/**
 * Service tag for the Node Redis integration, exposing pooled `ioredis`
 * clients through `takeClient` and a `use` helper that maps client failures
 * to `RedisError`.
 *
 * @category services
 * @since 4.0.0
 */
export class NodeRedis extends Context.Service<NodeRedis, {
  readonly takeClient: Effect.Effect<IoRedis.Redis, never, Scope.Scope>
  readonly use: <A>(f: (client: IoRedis.Redis) => Promise<A>) => Effect.Effect<A, Redis.RedisError>
}>()("@effect/platform-node/NodeRedis") {}

const make = Effect.fnUntraced(function*(options?: RedisOptions) {
  const pool = yield* Pool.makeWithTTL({
    acquire: Effect.acquireRelease(
      Effect.sync(() => new IoRedis.Redis(options ?? {})),
      (client) => Effect.promise(() => client.quit())
    ),
    min: 1,
    max: options?.maxPoolSize ?? 5,
    timeToLive: Duration.minutes(1)
  })

  const use = <A>(f: (client: IoRedis.Redis) => Promise<A>) =>
    Effect.scoped(
      Effect.flatMap(Pool.get(pool), (client) =>
        Effect.tryPromise({
          try: () => f(client),
          catch: (cause) => new Redis.RedisError({ cause })
        }))
    )

  const nodeRedis = Fn.identity<NodeRedis["Service"]>({
    takeClient: Pool.get(pool),
    use
  })

  const redis = yield* Redis.make({
    send: <A = unknown>(command: string, ...args: ReadonlyArray<string>) =>
      use((client) => client.call(command, ...args) as Promise<A>)
  })

  return Context.make(NodeRedis, nodeRedis).pipe(
    Context.add(Redis.Redis, redis)
  )
})

/**
 * Provides `Redis` and `NodeRedis` services backed by a pool of `ioredis`
 * clients created with the supplied options and closed when the layer scope
 * ends.
 *
 * @category layers
 * @since 4.0.0
 */
export const layer = (
  options?: RedisOptions | undefined
): Layer.Layer<Redis.Redis | NodeRedis> => Layer.effectContext(make(options))

/**
 * Provides `Redis` and `NodeRedis` services from `Config`-backed ioredis
 * options, closing the clients when the layer scope ends.
 *
 * @category layers
 * @since 4.0.0
 */
export const layerConfig: (
  options: Config.Wrap<RedisOptions>
) => Layer.Layer<Redis.Redis | NodeRedis, Config.ConfigError> = (
  options: Config.Wrap<RedisOptions>
): Layer.Layer<Redis.Redis | NodeRedis, Config.ConfigError> =>
  Layer.effectContext(
    Config.unwrap(options).pipe(
      Effect.flatMap(make)
    )
  )
