### Fixed

- Whether a payment with a long line of unproven payments built on it may still be held is found by looking at each of them once. Before, each one's ancestors were walked again for every payment built on them, so the work grew with the square of the line's length: over 500 it took 6.6 seconds, inside the write of `abortAction` and of every road that ends a payment, and takes 22 milliseconds. No answer moved.
