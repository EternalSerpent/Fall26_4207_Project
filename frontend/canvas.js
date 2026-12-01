// Draws strokes onto one canvas. Used by both the phone page and the projector page.
function createBoard(canvas) {
  const ctx = canvas.getContext("2d");
  ctx.lineCap = "round";
  ctx.lineJoin = "round";
  ctx.lineWidth = 6;
  const last = {};   // last point per player, so lines connect

  return {
    draw(msg) {
      const x = msg.x * canvas.width;    // convert 0-1 back to canvas pixels
      const y = msg.y * canvas.height;
      ctx.strokeStyle = msg.color;

      if (msg.phase === "start") {
        last[msg.player] = { x, y };
        ctx.beginPath();                 // a dot, so a tap leaves a mark
        ctx.moveTo(x, y);
        ctx.lineTo(x + 0.01, y);
        ctx.stroke();
      } else if (msg.phase === "move" && last[msg.player]) {
        const p = last[msg.player];
        ctx.beginPath();
        ctx.moveTo(p.x, p.y);
        ctx.lineTo(x, y);
        ctx.stroke();
        last[msg.player] = { x, y };
      } else if (msg.phase === "end") {
        delete last[msg.player];
      }
    },

    // Wipe the whole board (used when a new game starts)
    clear() {
      ctx.clearRect(0, 0, canvas.width, canvas.height);
      for (const k in last) delete last[k];
    },
  };
}