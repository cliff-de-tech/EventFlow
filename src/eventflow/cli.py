"""
EventFlow CLI

Command-line interface for managing EventFlow.
"""

import asyncio
import sys

import click
from rich.console import Console
from rich.table import Table

console = Console()


@click.group()
@click.version_option(version="1.0.0", prog_name="EventFlow")
def main():
    """EventFlow - Event-Driven Backend CLI"""
    pass


@main.command()
@click.option("--host", default="0.0.0.0", help="Host to bind to")
@click.option("--port", default=8000, help="Port to bind to")
@click.option("--workers", default=4, help="Number of workers")
@click.option("--reload", is_flag=True, help="Enable auto-reload")
def serve(host: str, port: int, workers: int, reload: bool):
    """Start the EventFlow API server."""
    import uvicorn
    
    console.print(f"[green]Starting EventFlow on {host}:{port}[/green]")
    
    uvicorn.run(
        "eventflow.app:app",
        host=host,
        port=port,
        workers=workers if not reload else 1,
        reload=reload,
    )


@main.command()
@click.argument("name")
@click.option("--topics", "-t", multiple=True, required=True, help="Topics to consume")
@click.option("--concurrency", default=1, help="Number of concurrent consumers")
def worker(name: str, topics: list[str], concurrency: int):
    """Start an event worker."""
    from eventflow.consumers.worker import EventWorker
    
    console.print(f"[green]Starting worker '{name}'[/green]")
    console.print(f"Topics: {', '.join(topics)}")
    
    async def run():
        w = EventWorker(
            name=name,
            topics=list(topics),
            concurrency=concurrency,
        )
        await w.run()
    
    asyncio.run(run())


@main.command()
def init_db():
    """Initialize database tables."""
    from eventflow.persistence import init_database
    
    console.print("[yellow]Initializing database...[/yellow]")
    asyncio.run(init_database())
    console.print("[green]Database initialized successfully![/green]")


@main.command()
@click.option("--yes", is_flag=True, help="Skip confirmation")
def drop_db(yes: bool):
    """Drop all database tables."""
    from eventflow.persistence.database import drop_database
    
    if not yes:
        if not click.confirm("This will delete ALL data. Continue?"):
            console.print("[yellow]Aborted[/yellow]")
            return
    
    asyncio.run(drop_database())
    console.print("[red]Database tables dropped[/red]")


@main.command()
def check():
    """Check system health."""
    from eventflow.persistence import check_database_connection
    from eventflow.core.broker import get_broker
    
    async def check_health():
        table = Table(title="Health Check")
        table.add_column("Component", style="cyan")
        table.add_column("Status", style="green")
        
        # Check database
        db_ok = await check_database_connection()
        table.add_row("Database", "✓ Connected" if db_ok else "✗ Failed")
        
        # Check broker
        try:
            broker = await get_broker()
            await broker.client.ping()
            table.add_row("Redis", "✓ Connected")
        except Exception as e:
            table.add_row("Redis", f"✗ Failed: {e}")
        
        console.print(table)
    
    asyncio.run(check_health())


@main.command()
@click.option("--count", default=100, help="Number of events to generate")
@click.option("--topic", default="events:demo", help="Topic to publish to")
def demo(count: int, topic: str):
    """Generate demo events."""
    from faker import Faker
    from eventflow.core import EventProducer
    from eventflow.schemas import EventMetadata, RawEvent, EventPriority
    import random
    
    fake = Faker()
    
    async def generate_events():
        producer = EventProducer(source="demo-generator")
        await producer.start()
        
        event_types = [
            "user.created",
            "user.login",
            "user.updated",
            "system.health_check",
            "business.order.created",
            "analytics.page_view",
        ]
        
        console.print(f"[yellow]Generating {count} demo events...[/yellow]")
        
        for i in range(count):
            event_type = random.choice(event_types)
            
            data = {
                "user_id": fake.uuid4(),
                "email": fake.email(),
                "timestamp": fake.iso8601(),
                "details": {"index": i},
            }
            
            event = RawEvent(
                metadata=EventMetadata(
                    source="demo-generator",
                    type=event_type,
                    priority=random.choice(list(EventPriority)),
                ),
                data=data,
            )
            
            await producer.publish(topic, event)
            
            if (i + 1) % 10 == 0:
                console.print(f"Published {i + 1}/{count} events")
        
        await producer.stop()
        console.print(f"[green]✓ Generated {count} events[/green]")
    
    asyncio.run(generate_events())


@main.command()
def info():
    """Show EventFlow configuration."""
    from eventflow.config import settings
    
    table = Table(title="EventFlow Configuration")
    table.add_column("Setting", style="cyan")
    table.add_column("Value", style="green")
    
    table.add_row("Environment", settings.environment)
    table.add_row("Debug", str(settings.debug))
    table.add_row("Host", settings.host)
    table.add_row("Port", str(settings.port))
    table.add_row("Workers", str(settings.workers))
    table.add_row("Batch Size", str(settings.event_batch_size))
    table.add_row("Max Retries", str(settings.max_retries))
    table.add_row("DLQ Enabled", str(settings.dlq_enabled))
    table.add_row("Log Level", settings.log_level)
    table.add_row("Log Format", settings.log_format)
    
    console.print(table)


if __name__ == "__main__":
    main()
