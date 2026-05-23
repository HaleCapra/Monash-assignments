/**
 * Flappy Bird Game - FIT2102 Assignment 1
 * 
 * This implementation uses Functional Reactive Programming (FRP) principles
 * with RxJS Observable streams for state management.
 * 
 * Key concepts:
 * - Pure functions for state transformations
 * - Immutable state
 * - Observable streams for user input and time
 * - scan operator for state accumulation
 */

import "./style.css";

import {
    Observable,
    interval,
    fromEvent,
    merge,
    catchError,
    filter,
    map,
    scan,
    switchMap,
    take,
    distinctUntilChanged,
} from "rxjs";
import { fromFetch } from "rxjs/fetch";

// ============================================================================
// TYPES AND CONSTANTS
// ============================================================================

/** Viewport dimensions */
const Viewport = {
    CANVAS_WIDTH: 600,
    CANVAS_HEIGHT: 400,
} as const;

/** Bird dimensions and physics */
const Birb = {
    WIDTH: 42,
    HEIGHT: 30,
    INITIAL_Y: Viewport.CANVAS_HEIGHT / 2,
    X_POSITION: 150, // Fixed horizontal position
} as const;

/** Game constants */
const Constants = {
    PIPE_WIDTH: 50,
    TICK_RATE_MS: 20, // 50 FPS for smooth gameplay
    GRAVITY: 0.3,
    FLAP_VELOCITY: -6,
    PIPE_SPEED: 2,
    INITIAL_LIVES: 3,
    BOUNCE_MIN: 3,
    BOUNCE_MAX: 7,
} as const;

/** Pipe data from CSV */
type PipeData = Readonly<{
    gap_y: number;
    gap_height: number;
    time: number;
}>;

/** Active pipe in game */
type Pipe = Readonly<{
    id: number;
    x: number;
    gap_y: number;      // Absolute position in pixels
    gap_height: number;  // Absolute height in pixels
    passed: boolean;
}>;

/** Bird state */
type Bird = Readonly<{
    y: number;
    velocity: number;
    lives: number;
}>;

/** Position history for ghost replay */
type PositionRecord = Readonly<{
    y: number;
    tick: number;
}>;

/** Ghost bird for replay */
type GhostBird = Readonly<{
    history: ReadonlyArray<PositionRecord>;
}>;

/** Complete game state */
type State = Readonly<{
    bird: Bird;
    pipes: ReadonlyArray<Pipe>;
    pipeData: ReadonlyArray<PipeData>;
    score: number;
    tick: number;
    gameEnd: boolean;
    gameStarted: boolean;
    ghostBirds: ReadonlyArray<GhostBird>;
    currentHistory: ReadonlyArray<PositionRecord>;
}>;

/** User input actions */
type Key = "Space" | "KeyR";

type Action = 
    | { type: "Tick" }
    | { type: "Flap" }
    | { type: "Restart" };

// ============================================================================
// UTILITY FUNCTIONS
// ============================================================================

/**
 * Generates a random number between min and max
 */
const randomBetween = (min: number, max: number): number =>
    Math.random() * (max - min) + min;

/**
 * Parse CSV content into pipe data
 */
const parseCSV = (csvContent: string): ReadonlyArray<PipeData> => {
    const lines = csvContent.trim().split('\n');
    // Skip header line
    return lines.slice(1).map(line => {
        const [gap_y, gap_height, time] = line.split(',').map(parseFloat);
        return { gap_y, gap_height, time };
    });
};

// ============================================================================
// STATE MANAGEMENT - PURE FUNCTIONS
// ============================================================================

/**
 * Creates initial game state
 */
const createInitialState = (pipeData: ReadonlyArray<PipeData>): State => ({
    bird: {
        y: Birb.INITIAL_Y,
        velocity: 0,
        lives: Constants.INITIAL_LIVES,
    },
    pipes: [],
    pipeData,
    score: 0,
    tick: 0,
    gameEnd: false,
    gameStarted: false,
    ghostBirds: [],
    currentHistory: [],
});

/**
 * Updates bird physics (gravity and velocity)
 */
const updateBirdPhysics = (bird: Bird): Bird => ({
    ...bird,
    velocity: bird.velocity + Constants.GRAVITY,
    y: Math.max(0, Math.min(
        Viewport.CANVAS_HEIGHT - Birb.HEIGHT,
        bird.y + bird.velocity
    )),
});

/**
 * Applies flap action to bird
 */
const flapBird = (bird: Bird): Bird => ({
    ...bird,
    velocity: Constants.FLAP_VELOCITY,
});

/**
 * Checks collision between bird and a pipe
 */
const checkPipeCollision = (bird: Bird, pipe: Pipe): boolean => {
    const birdLeft = Birb.X_POSITION;
    const birdRight = Birb.X_POSITION + Birb.WIDTH;
    const birdTop = bird.y;
    const birdBottom = bird.y + Birb.HEIGHT;
    
    const pipeLeft = pipe.x;
    const pipeRight = pipe.x + Constants.PIPE_WIDTH;
    const gapTop = pipe.gap_y - pipe.gap_height / 2;
    const gapBottom = pipe.gap_y + pipe.gap_height / 2;
    
    // Check horizontal overlap
    if (birdRight > pipeLeft && birdLeft < pipeRight) {
        // Check if bird is outside the gap
        return birdTop < gapTop || birdBottom > gapBottom;
    }
    
    return false;
};

/**
 * Determines collision type for bounce direction
 */
const getCollisionType = (bird: Bird, pipe?: Pipe): "top" | "bottom" => {
    if (bird.y <= 0) return "top";
    if (bird.y + Birb.HEIGHT >= Viewport.CANVAS_HEIGHT) return "bottom";
    if (pipe) {
        return bird.y + Birb.HEIGHT / 2 < pipe.gap_y ? "top" : "bottom";
    }
    return "bottom";
};

/**
 * Handles collision - bird loses life and bounces
 */
const handleCollision = (bird: Bird, collisionType: "top" | "bottom"): Bird => {
    const bounceVelocity = randomBetween(Constants.BOUNCE_MIN, Constants.BOUNCE_MAX);
    const newVelocity = collisionType === "top" ? bounceVelocity : -bounceVelocity;
    
    return {
        ...bird,
        velocity: newVelocity,
        lives: Math.max(0, bird.lives - 1),
    };
};

/**
 * Spawns new pipes based on current time
 */
const spawnPipes = (state: State): ReadonlyArray<Pipe> => {
    const currentTime = state.tick * Constants.TICK_RATE_MS / 1000;
    
    const newPipes = state.pipeData
        .filter(data => {
            const timeDiff = Math.abs(data.time - currentTime);
            const alreadySpawned = state.pipes.some(p => 
                Math.abs(p.x - Viewport.CANVAS_WIDTH) < 10 &&
                Math.abs(p.gap_y - data.gap_y * Viewport.CANVAS_HEIGHT) < 10
            );
            return timeDiff < Constants.TICK_RATE_MS / 1000 && !alreadySpawned;
        })
        .map(data => ({
            id: state.tick + Math.random(), // Unique ID
            x: Viewport.CANVAS_WIDTH,
            gap_y: data.gap_y * Viewport.CANVAS_HEIGHT,
            gap_height: data.gap_height * Viewport.CANVAS_HEIGHT,
            passed: false,
        }));
    
    return [...state.pipes, ...newPipes];
};

/**
 * Updates pipe positions and removes off-screen pipes
 */
const updatePipes = (pipes: ReadonlyArray<Pipe>, birdX: number): ReadonlyArray<Pipe> =>
    pipes
        .map(pipe => ({
            ...pipe,
            x: pipe.x - Constants.PIPE_SPEED,
            passed: pipe.passed || pipe.x + Constants.PIPE_WIDTH < birdX,
        }))
        .filter(pipe => pipe.x + Constants.PIPE_WIDTH > -50); // Keep pipes slightly off-screen

/**
 * Calculates score from passed pipes
 */
const calculateScore = (pipes: ReadonlyArray<Pipe>): number =>
    pipes.filter(p => p.passed).length;

/**
 * Main tick function - updates game state for one frame
 */
const tick = (state: State): State => {
    if (state.gameEnd || !state.gameStarted) return state;
    
    // Update bird physics
    let updatedBird = updateBirdPhysics(state.bird);
    
    // Check boundary collisions
    if (updatedBird.y <= 0 || updatedBird.y + Birb.HEIGHT >= Viewport.CANVAS_HEIGHT) {
        const collisionType = getCollisionType(updatedBird);
        updatedBird = handleCollision(updatedBird, collisionType);
    }
    
    // Check pipe collisions
    const collidedPipe = state.pipes.find(pipe => checkPipeCollision(updatedBird, pipe));
    if (collidedPipe) {
        const collisionType = getCollisionType(updatedBird, collidedPipe);
        updatedBird = handleCollision(updatedBird, collisionType);
    }
    
    // Update pipes (spawn new ones and move existing)
    const spawnedPipes = spawnPipes(state);
    const updatedPipes = updatePipes(spawnedPipes, Birb.X_POSITION);
    
    // Calculate score
    const score = calculateScore(updatedPipes);
    
    // Check game end conditions
    const allPipesGone = state.pipeData.length > 0 && 
        state.tick * Constants.TICK_RATE_MS / 1000 > 
        Math.max(...state.pipeData.map(p => p.time)) + 5;
    
    const gameEnd = updatedBird.lives <= 0 || allPipesGone;
    
    // Record bird position for ghost replay
    const newHistory: PositionRecord = { y: updatedBird.y, tick: state.tick };
    
    return {
        ...state,
        bird: updatedBird,
        pipes: updatedPipes,
        score,
        tick: state.tick + 1,
        gameEnd,
        currentHistory: [...state.currentHistory, newHistory],
    };
};

/**
 * Handles restart action
 */
const restart = (state: State): State => {
    // Save current run as ghost
    const newGhost: GhostBird = {
        history: state.currentHistory,
    };
    
    const ghostBirds = state.currentHistory.length > 0 
        ? [...state.ghostBirds, newGhost]
        : state.ghostBirds;
    
    return {
        ...createInitialState(state.pipeData),
        gameStarted: true,
        ghostBirds,
    };
};

/**
 * Main reducer function
 */
const reduceState = (state: State, action: Action): State => {
    switch (action.type) {
        case "Tick":
            return tick(state);
        case "Flap":
            return {
                ...state,
                bird: state.bird.lives > 0 ? flapBird(state.bird) : state.bird,
                gameStarted: true,
            };
        case "Restart":
            return state.gameEnd ? restart(state) : state;
        default:
            return state;
    }
};

// ============================================================================
// RENDERING (Side Effects)
// ============================================================================

/**
 * Creates an SVG element with given properties
 */
const createSvgElement = (
    namespace: string | null,
    name: string,
    props: Record<string, string> = {},
): SVGElement => {
    const elem = document.createElementNS(namespace, name) as SVGElement;
    Object.entries(props).forEach(([k, v]) => elem.setAttribute(k, v));
    return elem;
};

/**
 * Main render function - updates DOM based on state
 */
const render = (): ((s: State) => void) => {
    // Get DOM elements
    const svg = document.querySelector("#svgCanvas") as SVGSVGElement;
    const livesText = document.querySelector("#livesText") as HTMLElement;
    const scoreText = document.querySelector("#scoreText") as HTMLElement;
    
    svg.setAttribute(
        "viewBox",
        `0 0 ${Viewport.CANVAS_WIDTH} ${Viewport.CANVAS_HEIGHT}`,
    );
    
    return (state: State) => {
        // Clear previous frame
        svg.innerHTML = '';
        
        // Render pipes
        state.pipes.forEach(pipe => {
            const gapTop = pipe.gap_y - pipe.gap_height / 2;
            const gapBottom = pipe.gap_y + pipe.gap_height / 2;
            
            // Top pipe
            svg.appendChild(createSvgElement(svg.namespaceURI, "rect", {
                x: String(pipe.x),
                y: "0",
                width: String(Constants.PIPE_WIDTH),
                height: String(Math.max(0, gapTop)),
                fill: "green",
            }));
            
            // Bottom pipe
            svg.appendChild(createSvgElement(svg.namespaceURI, "rect", {
                x: String(pipe.x),
                y: String(gapBottom),
                width: String(Constants.PIPE_WIDTH),
                height: String(Math.max(0, Viewport.CANVAS_HEIGHT - gapBottom)),
                fill: "green",
            }));
        });
        
        // Render ghost birds
        state.ghostBirds.forEach((ghost, index) => {
            const position = ghost.history.find(h => h.tick === state.tick);
            if (position) {
                svg.appendChild(createSvgElement(svg.namespaceURI, "image", {
                    href: "assets/birb.png",
                    x: String(Birb.X_POSITION),
                    y: String(position.y),
                    width: String(Birb.WIDTH),
                    height: String(Birb.HEIGHT),
                    opacity: "0.3",
                    style: "filter: hue-rotate(180deg)",
                }));
            }
        });
        
        // Render bird
        svg.appendChild(createSvgElement(svg.namespaceURI, "image", {
            href: "assets/birb.png",
            x: String(Birb.X_POSITION),
            y: String(state.bird.y),
            width: String(Birb.WIDTH),
            height: String(Birb.HEIGHT),
            opacity: state.bird.lives > 0 ? "1" : "0.5",
        }));
        
        // Update UI text
        if (livesText) livesText.textContent = `Lives: ${state.bird.lives}`;
        if (scoreText) scoreText.textContent = `Score: ${state.score}`;
        
        // Show game messages
        if (state.gameEnd) {
            const gameOverText = createSvgElement(svg.namespaceURI, "text", {
                x: String(Viewport.CANVAS_WIDTH / 2),
                y: String(Viewport.CANVAS_HEIGHT / 2),
                "text-anchor": "middle",
                "font-size": "30",
                fill: "red",
                "font-weight": "bold",
            });
            gameOverText.textContent = "Game Over! Press R to restart";
            svg.appendChild(gameOverText);
            
            const finalScore = createSvgElement(svg.namespaceURI, "text", {
                x: String(Viewport.CANVAS_WIDTH / 2),
                y: String(Viewport.CANVAS_HEIGHT / 2 + 40),
                "text-anchor": "middle",
                "font-size": "20",
                fill: "black",
            });
            finalScore.textContent = `Final Score: ${state.score}`;
            svg.appendChild(finalScore);
        }
        
        if (!state.gameStarted) {
            const startText = createSvgElement(svg.namespaceURI, "text", {
                x: String(Viewport.CANVAS_WIDTH / 2),
                y: String(Viewport.CANVAS_HEIGHT / 2),
                "text-anchor": "middle",
                "font-size": "24",
                fill: "blue",
            });
            startText.textContent = "Press SPACE to start!";
            svg.appendChild(startText);
        }
    };
};

// ============================================================================
// MAIN GAME STREAM
// ============================================================================

/**
 * Creates the main game observable stream
 */
export const state$ = (csvContents: string): Observable<State> => {
    // Parse CSV data
    const pipeData = parseCSV(csvContents);
    const initialState = createInitialState(pipeData);
    
    // Create action streams
    const tick$ = interval(Constants.TICK_RATE_MS).pipe(
        map(() => ({ type: "Tick" as const }))
    );
    
    const key$ = fromEvent<KeyboardEvent>(document, "keypress");
    
    const flap$ = key$.pipe(
        filter(e => e.code === "Space"),
        map(() => ({ type: "Flap" as const }))
    );
    
    const restart$ = key$.pipe(
        filter(e => e.code === "KeyR"),
        map(() => ({ type: "Restart" as const }))
    );
    
    // Merge all actions
    const action$ = merge(tick$, flap$, restart$);
    
    // Create game state stream using scan
    return action$.pipe(
        scan(reduceState, initialState),
        distinctUntilChanged()
    );
};

// ============================================================================
// INITIALIZATION
// ============================================================================

if (typeof window !== "undefined") {
    const { protocol, hostname, port } = new URL(import.meta.url);
    const baseUrl = `${protocol}//${hostname}${port ? `:${port}` : ""}`;
    const csvUrl = `${baseUrl}/assets/map.csv`;

    // Fetch CSV file
    const csv$ = fromFetch(csvUrl).pipe(
        switchMap(response => {
            if (response.ok) {
                return response.text();
            } else {
                throw new Error(`Fetch error: ${response.status}`);
            }
        }),
        catchError(err => {
            console.error("Error fetching the CSV file:", err);
            throw err;
        }),
    );

    // Wait for first click to start
    const click$ = fromEvent(document.body, "mousedown").pipe(take(1));

    csv$.pipe(
        switchMap(contents =>
            click$.pipe(switchMap(() => state$(contents))),
        ),
    ).subscribe(render());
}
