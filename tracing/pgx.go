package tracing

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// PGXTracer turns every SQL statement into a child span. It only creates spans
// when the context already belongs to a trace: the outbox poller runs queries
// from a background context once per second, and tracing those would produce a
// stream of single-span traces with no request to attach them to.
type PGXTracer struct {
	tracer trace.Tracer
}

var _ pgx.QueryTracer = (*PGXTracer)(nil)

func NewPGXTracer() *PGXTracer {
	return &PGXTracer{tracer: otel.Tracer("pgx")}
}

type pgxSpanKey struct{}

type pgxSpan struct {
	span trace.Span
}

func (t *PGXTracer) TraceQueryStart(
	ctx context.Context,
	_ *pgx.Conn,
	data pgx.TraceQueryStartData,
) context.Context {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ctx
	}

	operation := sqlOperation(data.SQL)

	ctx, span := t.tracer.Start(ctx, "db."+operation,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("db.system", "postgresql"),
			attribute.String("db.system.name", "postgresql"),
			attribute.String("db.operation.name", operation),
			attribute.String("db.query.text", truncateSQL(data.SQL)),
		),
	)

	return context.WithValue(ctx, pgxSpanKey{}, &pgxSpan{span: span})
}

func (t *PGXTracer) TraceQueryEnd(
	ctx context.Context,
	_ *pgx.Conn,
	data pgx.TraceQueryEndData,
) {
	traced, ok := ctx.Value(pgxSpanKey{}).(*pgxSpan)
	if !ok {
		return
	}

	if data.Err != nil {
		traced.span.RecordError(data.Err)
		traced.span.SetStatus(codes.Error, data.Err.Error())
	} else {
		traced.span.SetAttributes(
			attribute.Int64("db.response.returned_rows", data.CommandTag.RowsAffected()),
		)
	}

	traced.span.End()
}

// sqlOperation extracts the leading keyword so spans read db.SELECT/db.INSERT
// instead of a generic db.query.
func sqlOperation(sql string) string {
	fields := strings.Fields(strings.TrimSpace(sql))
	if len(fields) == 0 {
		return "query"
	}

	return strings.ToUpper(fields[0])
}

// truncateSQL keeps spans small; parameter values are not part of the SQL text
// anyway (pgx sends them separately), so this is safe to store.
func truncateSQL(sql string) string {
	const limit = 2000

	runes := []rune(strings.TrimSpace(sql))
	if len(runes) <= limit {
		return string(runes)
	}

	return string(runes[:limit]) + "…"
}
