use spacetimedb::{table, reducer, view, Table, ReducerContext, Identity, AnonymousViewContext, ViewContext, Query};

#[table(accessor = player, public)]
pub struct Player {
    #[primary_key]
    pub identity: Identity,
    pub name: String,
    pub x: u64,
    pub credits: u64,
    pub online: bool,
}

#[view(accessor = v_players, public)]
fn v_players(ctx: &AnonymousViewContext) -> impl Query<Player> {
    ctx.from.player()
}

#[view(accessor = v_my_player, public)]
fn v_my_player(ctx: &ViewContext) -> Option<Player> {
    ctx.db.player().identity().find(ctx.sender())
}

#[reducer(client_connected)]
pub fn client_connected(ctx: &ReducerContext) {
    if ctx.db.player().identity().find(ctx.sender()).is_none() {
        ctx.db.player().insert(Player {
            identity: ctx.sender(),
            name: format!("Player-{}", &ctx.sender().to_hex().to_string()[..6]),
            x: 0,
            credits: 1000,
            online: true,
        });
    } else {
        let p = ctx.db.player().identity().find(ctx.sender()).unwrap();
        ctx.db.player().identity().update(Player { online: true, ..p });
    }
}

#[reducer(client_disconnected)]
pub fn client_disconnected(ctx: &ReducerContext) {
    if let Some(p) = ctx.db.player().identity().find(ctx.sender()) {
        ctx.db.player().identity().update(Player { online: false, ..p });
    }
}

// Rapid field-update reducers — call in tight loops to trigger stale diffs
#[reducer]
pub fn move_player(ctx: &ReducerContext, new_x: u64) -> Result<(), String> {
    let p = ctx.db.player().identity().find(ctx.sender()).ok_or("no player")?;
    ctx.db.player().identity().update(Player { x: new_x, ..p });
    Ok(())
}

#[reducer]
pub fn set_name(ctx: &ReducerContext, name: String) -> Result<(), String> {
    let p = ctx.db.player().identity().find(ctx.sender()).ok_or("no player")?;
    ctx.db.player().identity().update(Player { name, ..p });
    Ok(())
}

#[reducer]
pub fn add_credits(ctx: &ReducerContext, amount: u64) -> Result<(), String> {
    let p = ctx.db.player().identity().find(ctx.sender()).ok_or("no player")?;
    ctx.db.player().identity().update(Player { credits: p.credits + amount, ..p });
    Ok(())
}
