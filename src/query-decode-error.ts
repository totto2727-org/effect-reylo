import { Data } from 'effect'

export class QueryDecodeError extends Data.TaggedError('QueryDecodeError')<{
  cause: unknown
}> {
  public override message = 'Failed to decode the query result'
}
