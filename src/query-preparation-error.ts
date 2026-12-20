import { Data } from 'effect'

export class QueryPreparationError extends Data.TaggedError('QueryPreparationError')<{
  cause: unknown
}> {
  public override message = 'Failed to prepare the query'
}
