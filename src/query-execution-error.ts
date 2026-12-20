import { Data } from 'effect'

export class QueryExecutionError extends Data.TaggedError('QueryExecutionError')<{
  cause: unknown
}> {
  public override message = 'Failed to execute the query'
}
